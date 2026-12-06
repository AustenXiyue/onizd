/*
 *
 * This file is part of onizd, copyright ©2026 AustenXiyue.
 *
 * onizd is free software: you can redistribute it and/or modify it under the
 * terms of the GNU General Public License as published by the Free Software
 * Foundation, either version 3 of the License, or (at your option) any later
 * version.
 *
 * onizd is distributed in the hope that it will be useful, but WITHOUT ANY
 * WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
 * FOR A PARTICULAR PURPOSE. See the GNU General Public License for more
 * details.
 *
 * You should have received a copy of the GNU General Public License along with
 * onizd. If not, see <https://www.gnu.org/licenses/>.
 *
 */

//! Named channels: shared, unlimited stores of gases, liquids, solids, power
//! and heat.
//! Anyone who knows a channel's name can put things into it or take them out.
//! Unlike the per-point queues in `Map`, a channel never refuses a deposit.
//! Elements are kept separately, merged into one stock per element; other
//! items (food, eggs, equipment...) are kept whole, one by one, in the order
//! they came in. Power (joules) and heat (kDTU) are plain amounts: what goes
//! in can come out again, and no more.

use std::{
    cmp::Ordering,
    collections::{VecDeque, hash_map::{HashMap,Entry}},
};
use serde::{Serialize,Deserialize};
use serde_json::{Value,json};
use crate::*;

/// Longest channel name we accept, in characters.
pub const MAX_CHANNEL: usize = 32;
/// Most entries of each kind `contents` lists.
pub const MAX_LISTED: usize = 20;
/// Most heat, in kDTU, one `send_heat` or `recv_heat` may move.
pub const MAX_HEAT: f64 = 1e9;

/// All of one element held in one channel. Mass and temperature are kept as
/// `f64`, so that adding a 1kg packet to a stock of many tonnes is not lost to
/// rounding.
#[derive(Clone,Copy,Debug,PartialEq,Serialize,Deserialize)]
pub struct Stock {
    /// kg
    mass: f64,
    /// K
    temperature: f64,
    germs: Option<StockGerms>,
}

#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub struct StockGerms {
    id: i32,
    count: i64,
}

/// An item that is not a plain element, as the client serialized it.
#[derive(Clone,Debug,PartialEq,Serialize,Deserialize)]
pub struct StoredObject {
    /// The item's prefab tag, so receivers can ask for one kind.
    tag: String,
    /// Base64, exactly as `send_object` carried it.
    data: String,
}

#[derive(Default,Debug,Serialize,Deserialize)]
pub struct Channel {
    #[serde(default)]
    gas: HashMap<i32, Stock>,
    #[serde(default)]
    liquid: HashMap<i32, Stock>,
    #[serde(default)]
    solid: HashMap<i32, Stock>,
    #[serde(default)]
    objects: VecDeque<StoredObject>,
    /// J
    #[serde(default)]
    energy: u64,
    /// kDTU (kJ)
    #[serde(default)]
    heat: f64,
}

impl Channel {
    fn stocks(&mut self, phase: Phase) -> &mut HashMap<i32, Stock> {
        match phase {
            Phase::Gas => &mut self.gas,
            Phase::Liquid => &mut self.liquid,
            Phase::Solid => &mut self.solid,
        }
    }
    fn is_empty(&self) -> bool {
        self.gas.is_empty() && self.liquid.is_empty() && self.solid.is_empty()
            && self.objects.is_empty() && self.energy == 0 && self.heat <= 0.0
    }
}

#[derive(Default,Debug,Serialize,Deserialize)]
#[serde(transparent)]
pub struct Bank {
    channels: HashMap<String, Channel>,
}

impl Bank {
    pub fn is_empty(&self) -> bool { self.channels.is_empty() }
    /// Puts a packet into a channel. Always succeeds.
    pub fn deposit(&mut self, channel: &str, phase: Phase, packet: &MatPacket) {
        let stocks = self.channels.entry(channel.to_owned())
            .or_insert_with(Channel::default).stocks(phase);
        let mass = packet.mass as f64;
        let temperature = packet.temperature as f64;
        let germs = packet.germs.filter(|x| x.count > 0)
            .map(|x| StockGerms { id: x.id, count: x.count as i64 });
        match stocks.entry(packet.element) {
            Entry::Vacant(entry) => {
                entry.insert(Stock { mass, temperature, germs });
            },
            Entry::Occupied(mut entry) => {
                let stock = entry.get_mut();
                let total = stock.mass + mass;
                stock.temperature = (stock.temperature * stock.mass
                                     + temperature * mass) / total;
                stock.mass = total;
                // Same rule as `Germs::merge`: one kind of germ per stock; when
                // two kinds meet, the larger count wins (the lower id on a
                // tie) and the other is lost.
                stock.germs = match (stock.germs, germs) {
                    (None, x) | (x, None) => x,
                    (Some(a), Some(b)) if a.id == b.id =>
                        Some(StockGerms { id: a.id,
                                          count: a.count.saturating_add(b.count) }),
                    (Some(a), Some(b)) =>
                        if b.count > a.count
                            || (b.count == a.count && b.id < a.id) { Some(b) }
                        else { Some(a) },
                };
            },
        }
    }
    /// Takes up to one full packet out of a channel: of `element` if given,
    /// otherwise of whichever element the channel holds the most of. Germs
    /// leave in proportion to the mass taken. Returns `None` if there was
    /// nothing suitable.
    pub fn withdraw(&mut self, channel_name: &str, phase: Phase,
                    element: Option<i32>) -> Option<MatPacket> {
        let channel = self.channels.get_mut(channel_name)?;
        let stocks = channel.stocks(phase);
        let element = match element {
            Some(x) => x,
            None => *stocks.iter()
                .max_by(|a, b| a.1.mass.partial_cmp(&b.1.mass)
                        .unwrap_or(Ordering::Equal)
                        // deterministic on a tie: the lower id
                        .then(b.0.cmp(a.0)))?
                .0,
        };
        let stock = stocks.get_mut(&element)?;
        let mass = stock.mass.min(phase.get_max_stack_size() as f64);
        let all = mass >= stock.mass;
        let germs = match stock.germs {
            None => None,
            Some(ref mut germs) => {
                let count = if all { germs.count }
                    else { (germs.count as f64 * mass / stock.mass).round() as i64 };
                let count = count.min(i32::MAX as i64);
                germs.count -= count;
                if count > 0 { Some(Germs { id: germs.id, count: count as i32 }) }
                else { None }
            },
        };
        let packet = MatPacket {
            element,
            mass: mass as f32,
            temperature: stock.temperature as f32,
            germs,
        };
        if all { stocks.remove(&element); }
        else {
            stock.mass -= mass;
            if stock.germs.map_or(false, |x| x.count <= 0) { stock.germs = None }
        }
        if channel.is_empty() { self.channels.remove(channel_name); }
        Some(packet)
    }
    /// Puts a whole item into a channel. Always succeeds.
    pub fn deposit_object(&mut self, channel: &str, tag: &str, data: String) {
        self.channels.entry(channel.to_owned())
            .or_insert_with(Channel::default)
            .objects.push_back(StoredObject { tag: tag.to_owned(), data });
    }
    /// Takes the oldest item out of a channel, or the oldest with the given
    /// tag. Returns its data (Base64), or `None` if there was nothing
    /// suitable.
    pub fn withdraw_object(&mut self, channel_name: &str, tag: Option<&str>)
                           -> Option<String> {
        let channel = self.channels.get_mut(channel_name)?;
        let index = match tag {
            None => 0,
            Some(tag) => channel.objects.iter().position(|x| x.tag == tag)?,
        };
        let object = channel.objects.remove(index)?;
        if channel.is_empty() { self.channels.remove(channel_name); }
        Some(object.data)
    }
    /// Puts power into a channel. Always succeeds (it saturates at `u64::MAX`
    /// joules, which nobody will reach).
    pub fn deposit_joules(&mut self, channel: &str, joules: u32) {
        let channel = self.channels.entry(channel.to_owned())
            .or_insert_with(Channel::default);
        channel.energy = channel.energy.saturating_add(joules as u64);
    }
    /// Takes up to `max` joules out of a channel; returns how many it took.
    pub fn withdraw_joules(&mut self, channel_name: &str, max: u32) -> u32 {
        let channel = match self.channels.get_mut(channel_name) {
            Some(x) => x, None => return 0,
        };
        let joules = channel.energy.min(max as u64);
        channel.energy -= joules;
        if channel.is_empty() { self.channels.remove(channel_name); }
        joules as u32
    }
    /// Puts heat (kDTU, finite and positive: the caller checks) into a
    /// channel. Always succeeds.
    pub fn deposit_heat(&mut self, channel: &str, kdtu: f64) {
        self.channels.entry(channel.to_owned())
            .or_insert_with(Channel::default).heat += kdtu;
    }
    /// Takes up to `max` kDTU of heat out of a channel; returns how much it
    /// took.
    pub fn withdraw_heat(&mut self, channel_name: &str, max: f64) -> f64 {
        let channel = match self.channels.get_mut(channel_name) {
            Some(x) => x, None => return 0.0,
        };
        let kdtu = channel.heat.min(max).max(0.0);
        channel.heat -= kdtu;
        // what rounding leaves behind is not worth keeping a channel for
        if channel.heat < 1e-6 { channel.heat = 0.0 }
        if channel.is_empty() { self.channels.remove(channel_name); }
        kdtu
    }
    /// What a channel holds, for display: per phase, the elements held most
    /// of (up to `MAX_LISTED`, with mass and temperature) and how many
    /// elements there are in all; the same for items, by count per tag.
    pub fn contents(&self, channel_name: &str) -> Value {
        let empty = Channel::default();
        let channel = self.channels.get(channel_name).unwrap_or(&empty);
        let list = |stocks: &HashMap<i32, Stock>| {
            let mut sorted: Vec<_> = stocks.iter().collect();
            sorted.sort_by(|a, b| b.1.mass.partial_cmp(&a.1.mass)
                           .unwrap_or(Ordering::Equal).then(a.0.cmp(b.0)));
            json!({
                "total": sorted.len(),
                "items": sorted.iter().take(MAX_LISTED).map(|(element, stock)| json!({
                    "element": element,
                    "mass": stock.mass,
                    "temperature": stock.temperature,
                })).collect::<Vec<_>>(),
            })
        };
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for object in channel.objects.iter() {
            *counts.entry(&object.tag).or_insert(0) += 1;
        }
        let mut counts: Vec<_> = counts.into_iter().collect();
        counts.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(b.0)));
        json!({
            "gas": list(&channel.gas),
            "liquid": list(&channel.liquid),
            "solid": list(&channel.solid),
            "energy": channel.energy,
            "heat": channel.heat,
            "objects": {
                "total": counts.len(),
                "items": counts.iter().take(MAX_LISTED).map(|(tag, count)| json!({
                    "tag": tag,
                    "count": count,
                })).collect::<Vec<_>>(),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WATER: i32 = 1836671383;
    const ETHANOL: i32 = -87974045;
    const OXYGEN: i32 = -1528777920;

    fn packet(element: i32, mass: f32, temperature: f32,
              germs: Option<(i32, i32)>) -> MatPacket {
        MatPacket { element, mass, temperature,
                    germs: germs.map(|(id, count)| Germs { id, count }) }
    }

    #[test]
    fn merges_mass_temperature_and_germs() {
        let mut bank = Bank::default();
        bank.deposit("c", Phase::Liquid, &packet(WATER, 10.0, 300.0, Some((0, 1000))));
        bank.deposit("c", Phase::Liquid, &packet(WATER, 30.0, 340.0, Some((0, 500))));
        let stock = bank.channels["c"].liquid[&WATER];
        assert_eq!(stock.mass, 40.0);
        assert!((stock.temperature - 330.0).abs() < 1e-9);
        assert_eq!(stock.germs, Some(StockGerms { id: 0, count: 1500 }));
        // a different germ with fewer members loses...
        bank.deposit("c", Phase::Liquid, &packet(WATER, 1.0, 330.0, Some((3, 10))));
        assert_eq!(bank.channels["c"].liquid[&WATER].germs.unwrap().id, 0);
        // ...and one with more wins
        bank.deposit("c", Phase::Liquid, &packet(WATER, 1.0, 330.0, Some((3, 9000))));
        assert_eq!(bank.channels["c"].liquid[&WATER].germs,
                   Some(StockGerms { id: 3, count: 9000 }));
    }

    #[test]
    fn withdraws_one_packet_with_proportional_germs() {
        let mut bank = Bank::default();
        bank.deposit("c", Phase::Liquid, &packet(WATER, 10.0, 300.0, Some((0, 1000))));
        bank.deposit("c", Phase::Liquid, &packet(WATER, 15.0, 300.0, Some((0, 1500))));
        let got = bank.withdraw("c", Phase::Liquid, None).unwrap();
        assert_eq!((got.element, got.mass), (WATER, 10.0));
        assert_eq!(got.germs, Some(Germs { id: 0, count: 1000 }));
        let got = bank.withdraw("c", Phase::Liquid, None).unwrap();
        assert_eq!(got.mass, 10.0);
        let got = bank.withdraw("c", Phase::Liquid, None).unwrap();
        assert_eq!(got.mass, 5.0);
        assert_eq!(got.germs, Some(Germs { id: 0, count: 500 }));
        // empty stocks and channels go away
        assert!(bank.withdraw("c", Phase::Liquid, None).is_none());
        assert!(bank.is_empty());
    }

    #[test]
    fn filters_by_element_and_phase() {
        let mut bank = Bank::default();
        bank.deposit("c", Phase::Liquid, &packet(WATER, 2.0, 300.0, None));
        bank.deposit("c", Phase::Liquid, &packet(ETHANOL, 5.0, 280.0, None));
        assert!(bank.withdraw("c", Phase::Gas, None).is_none());
        assert!(bank.withdraw("other", Phase::Liquid, None).is_none());
        assert_eq!(bank.withdraw("c", Phase::Liquid, Some(WATER)).unwrap().element,
                   WATER);
        assert!(bank.withdraw("c", Phase::Liquid, Some(WATER)).is_none());
        // with no filter, the element held most of comes first
        bank.deposit("c", Phase::Liquid, &packet(WATER, 1.0, 300.0, None));
        assert_eq!(bank.withdraw("c", Phase::Liquid, None).unwrap().element,
                   ETHANOL);
        // gas packets top out at 1kg
        bank.deposit("g", Phase::Gas, &packet(OXYGEN, 1.0, 300.0, None));
        bank.deposit("g", Phase::Gas, &packet(OXYGEN, 1.0, 300.0, None));
        assert_eq!(bank.withdraw("g", Phase::Gas, None).unwrap().mass, 1.0);
    }

    #[test]
    fn large_stocks_keep_small_deposits() {
        let mut bank = Bank::default();
        for _ in 0 .. 100_000 {
            bank.deposit("c", Phase::Liquid, &packet(WATER, 10.0, 300.0, None));
        }
        bank.deposit("c", Phase::Liquid, &packet(WATER, 0.001, 300.0, None));
        let mass = bank.channels["c"].liquid[&WATER].mass;
        assert!((mass - 1_000_000.001).abs() < 1e-6, "{}", mass);
    }

    #[test]
    fn solids_merge_and_come_out_in_rail_sized_packets() {
        const IRON_ORE: i32 = -1;
        let mut bank = Bank::default();
        bank.deposit("c", Phase::Solid, &packet(IRON_ORE, 20.0, 300.0, None));
        bank.deposit("c", Phase::Solid, &packet(IRON_ORE, 15.0, 335.0, None));
        let got = bank.withdraw("c", Phase::Solid, Some(IRON_ORE)).unwrap();
        assert_eq!(got.mass, 20.0);
        assert!((got.temperature - 315.0).abs() < 1e-3);
        assert_eq!(bank.withdraw("c", Phase::Solid, None).unwrap().mass, 15.0);
        assert!(bank.is_empty());
    }

    #[test]
    fn objects_come_out_oldest_first_or_by_tag() {
        let mut bank = Bank::default();
        bank.deposit_object("c", "Egg", "e1".to_owned());
        bank.deposit_object("c", "Meal", "m1".to_owned());
        bank.deposit_object("c", "Egg", "e2".to_owned());
        assert_eq!(bank.withdraw_object("c", Some("Meal")).as_deref(), Some("m1"));
        assert!(bank.withdraw_object("c", Some("Meal")).is_none());
        // a stock of something else keeps the channel alive meanwhile
        bank.deposit("c", Phase::Gas, &packet(OXYGEN, 1.0, 300.0, None));
        assert_eq!(bank.withdraw_object("c", None).as_deref(), Some("e1"));
        assert_eq!(bank.withdraw_object("c", None).as_deref(), Some("e2"));
        assert!(bank.withdraw_object("c", None).is_none());
        assert!(!bank.is_empty());
        bank.withdraw("c", Phase::Gas, None);
        assert!(bank.is_empty());
    }

    #[test]
    fn lists_contents_largest_first_and_capped() {
        let mut bank = Bank::default();
        for element in 0 .. 25 {
            bank.deposit("c", Phase::Liquid, &packet(element, 1.0 + element as f32, 300.0, None));
        }
        bank.deposit_object("c", "Egg", "e1".to_owned());
        bank.deposit_object("c", "Meal", "m1".to_owned());
        bank.deposit_object("c", "Meal", "m2".to_owned());
        let contents = bank.contents("c");
        assert_eq!(contents["liquid"]["total"], 25);
        let items = contents["liquid"]["items"].as_array().unwrap();
        assert_eq!(items.len(), MAX_LISTED);
        assert_eq!(items[0]["element"], 24);
        assert_eq!(contents["objects"]["items"][0], json!({"tag": "Meal", "count": 2}));
        assert_eq!(contents["gas"]["total"], 0);
        assert_eq!(bank.contents("nothing")["solid"]["total"], 0);
    }

    #[test]
    fn saves_and_loads() {
        let mut bank = Bank::default();
        bank.deposit("水", Phase::Liquid, &packet(WATER, 7.5, 300.0, Some((2, 42))));
        bank.deposit("air", Phase::Gas, &packet(OXYGEN, 0.5, 290.0, None));
        bank.deposit_object("air", "Egg", "e1".to_owned());
        let json = serde_json::to_value(&bank).unwrap();
        let mut loaded: Bank = serde_json::from_value(json).unwrap();
        assert_eq!(loaded.channels["水"].liquid[&WATER],
                   bank.channels["水"].liquid[&WATER]);
        assert_eq!(loaded.withdraw("air", Phase::Gas, None).unwrap().mass, 0.5);
        assert_eq!(loaded.withdraw_object("air", None).as_deref(), Some("e1"));
    }

    #[test]
    fn power_and_heat_come_out_as_much_as_went_in() {
        let mut bank = Bank::default();
        assert_eq!(bank.withdraw_joules("p", 100), 0);
        assert_eq!(bank.withdraw_heat("p", 100.0), 0.0);
        bank.deposit_joules("p", u32::MAX);
        bank.deposit_joules("p", 10);
        bank.deposit_heat("p", 2.5);
        bank.deposit_heat("p", 1.0);
        let contents = bank.contents("p");
        assert_eq!(contents["energy"], u32::MAX as u64 + 10);
        assert_eq!(contents["heat"], 3.5);
        let json = serde_json::to_value(&bank).unwrap();
        let mut loaded: Bank = serde_json::from_value(json).unwrap();
        assert_eq!(loaded.withdraw_joules("p", u32::MAX), u32::MAX);
        assert_eq!(loaded.withdraw_joules("p", 100), 10);
        assert_eq!(loaded.withdraw_heat("p", 3.0), 3.0);
        assert_eq!(loaded.withdraw_heat("p", 3.0), 0.5);
        // nothing left: the channel is gone
        assert!(loaded.is_empty());
    }
}
