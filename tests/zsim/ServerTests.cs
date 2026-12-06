// Server-side simulation: starts a real onizd.exe and talks to it over
// loopback TCP, either byte-for-byte (RawClient, for fault injection) or
// through the mod's own Network class.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Ionic.Zlib;

namespace ZTransport {

    class ServerProc : IDisposable {
        Process proc;
        public int port;
        public StringBuilder log = new StringBuilder();

        public ServerProc(string exe, string extra_args) {
            var l = new TcpListener(IPAddress.Loopback, 0); l.Start();
            port = ((IPEndPoint)l.LocalEndpoint).Port; l.Stop();
            proc = new Process();
            proc.StartInfo = new ProcessStartInfo(exe, "-l 127.0.0.1:" + port + " " + extra_args) {
                UseShellExecute = false, RedirectStandardError = true, CreateNoWindow = true,
            };
            proc.ErrorDataReceived += (s, e) => { if (e.Data != null) lock (log) log.AppendLine(e.Data); };
            proc.Start();
            proc.BeginErrorReadLine();
            Program.WaitFor(() => { lock (log) return log.ToString().Contains("Listening"); }, 5000);
        }

        public void Kill() { if (!proc.HasExited) { proc.Kill(); proc.WaitForExit(); } }
        public void Dispose() { Kill(); }
    }

    // A client that speaks oniz directly, so tests control every byte.
    class RawClient : IDisposable {
        TcpClient tcp;
        NetworkStream ns;
        bool compressed;
        ZlibStream zout;
        MemoryStream zmem = new MemoryStream();
        BlockingCollection<JObject> lines = new BlockingCollection<JObject>();
        public ManualResetEventSlim read_gate = new ManualResetEventSlim(true);
        public volatile bool closed;
        public JObject handshake_reply;

        public RawClient(int port, bool compressed, int version = 2, int receive_buffer = 0) {
            this.compressed = compressed;
            tcp = new TcpClient();
            if (receive_buffer > 0) tcp.ReceiveBufferSize = receive_buffer;
            tcp.NoDelay = true;
            tcp.Connect(IPAddress.Loopback, port);
            ns = tcp.GetStream();
            var hello = new JObject { { "type", "hello" }, { "proto", "oniz" }, { "version", version } };
            if (compressed) hello["compression"] = "Zlib";
            byte[] h = Encoding.UTF8.GetBytes(hello.ToString(Formatting.None) + "\n");
            ns.Write(h, 0, h.Length);
            if (compressed) {
                zout = new ZlibStream(zmem, CompressionMode.Compress, CompressionLevel.BestCompression, true);
                zout.FlushMode = FlushType.Sync;
            }
            new Thread(ReadLoop) { IsBackground = true }.Start();
            handshake_reply = Next(5000);
        }

        void ReadLoop() {
            try {
                // The mod's own line reader (P1/P2 check it in isolation).
                var reader = new ProtoReader(ns, compressed);
                while (true) {
                    read_gate.Wait();
                    string line = reader.ReadLine();
                    if (line == null) break;
                    lines.Add(JObject.Parse(line));
                }
            }
            catch (Exception e) { Debug.Log("[raw client] " + e.GetType().Name + ": " + e.Message); }
            closed = true;
        }

        public byte[] Encode(JObject m) {
            byte[] b = Encoding.UTF8.GetBytes(m.ToString(Formatting.None) + "\n");
            if (!compressed) return b;
            zout.Write(b, 0, b.Length);
            byte[] o = zmem.ToArray();
            zmem.SetLength(0);
            return o;
        }

        public void Send(JObject m) { byte[] b = Encode(m); ns.Write(b, 0, b.Length); }

        // Sends the encoded message in pieces, cut at the given offsets, with a pause between.
        public void SendSplit(JObject m, Func<byte[], int[]> cuts, int pause_ms) {
            byte[] b = Encode(m);
            int prev = 0;
            foreach (int cut in cuts(b)) {
                ns.Write(b, prev, cut - prev); ns.Flush(); prev = cut;
                Thread.Sleep(pause_ms);
            }
            ns.Write(b, prev, b.Length - prev);
        }

        public JObject Next(int ms) { JObject x; return lines.TryTake(out x, ms) ? x : null; }

        // Next message of the given type, skipping others; counts what was skipped.
        public JObject Expect(string type, int ms, out int skipped) {
            skipped = 0;
            var sw = Stopwatch.StartNew();
            while (sw.ElapsedMilliseconds < ms) {
                JObject m = Next((int)Math.Max(1, ms - sw.ElapsedMilliseconds));
                if (m == null) return null;
                if ((string)m["type"] == type) return m;
                Debug.Log("[raw client] skipped " + m.ToString(Formatting.None).Substring(0, Math.Min(120, m.ToString(Formatting.None).Length)));
                skipped++;
            }
            return null;
        }
        public JObject Expect(string type, int ms) { int s; return Expect(type, ms, out s); }

        public void Dispose() { tcp.Close(); }
    }

    static class ServerTests {
        static JObject Msg(string type, int x, int y, int cookie) {
            return new JObject { { "type", type }, { "x", x }, { "y", y }, { "cookie", cookie } };
        }

        const int WATER = 1836671383, ETHANOL = -87974045, OXYGEN = -1528777920;
        // The server knows no elements; any id does for a solid.
        const int ROCK = 12345;

        // send_packet into a channel; returns the server's reply (null: none).
        static JObject Put(RawClient c, string channel, string phase, int element,
                           double mass, double temperature, JObject germs = null) {
            var m = Msg("send_packet", 1, 1, 1); m["phase"] = phase; m["channel"] = channel;
            var p = new JObject { { "element", element }, { "mass", mass }, { "temperature", temperature } };
            if (germs != null) p["germs"] = germs;
            m["packet"] = p;
            try { c.Send(m); } catch (IOException) { return null; } // server hung up
            return c.Expect("sent_packet", 3000);
        }

        // recv_packet from a channel (or, with channel null, from point 2,2);
        // returns the packet, JSON null when empty, or null with no reply.
        static JToken Take(RawClient c, string channel, string phase, int? element = null) {
            var m = Msg("recv_packet", 2, 2, 2); m["phase"] = phase;
            if (channel != null) m["channel"] = channel;
            if (element != null) m["element"] = element.Value;
            try { c.Send(m); } catch (IOException) { return null; } // server hung up
            JObject r = c.Expect("got_packet", 3000);
            return r == null ? null : r["packet"];
        }

        // Checks a taken packet; adds a description of any mismatch to `errors`.
        static void Check(List<string> errors, string what, JToken p, int element,
                          double mass, double temperature, int germs = -1) {
            bool ok = p != null && p.Type == JTokenType.Object
                && (int)p["element"] == element
                && Math.Abs((double)p["mass"] - mass) < 1e-4
                && Math.Abs((double)p["temperature"] - temperature) < 1e-2
                && (germs < 0 ? p["germs"] == null || p["germs"].Type == JTokenType.Null
                    : p["germs"] != null && p["germs"].Type == JTokenType.Object
                      && (int)p["germs"]["count"] == germs);
            if (!ok) errors.Add(what + ": " + (p == null ? "no reply" : p.ToString(Formatting.None)));
        }

        static bool Empty(JToken p) { return p != null && p.Type == JTokenType.Null; }

        public static void Run(string[] args) {
            if (args.Length < 2) {
                Console.WriteLine("usage: zsim server <path to onizd.exe> [--fast]");
                Environment.Exit(1);
            }
            // Process.Start needs an absolute path here.
            string exe = Path.GetFullPath(args[1]);
            bool skip_slow = args.Length > 2 && args[2] == "--fast";
            Console.WriteLine("onizd simulation against " + Path.GetFileName(exe));
            Console.WriteLine();
            var rng = new Random(1234);

            // S1: an object reaches the receiver without any further traffic.
            using (var srv = new ServerProc(exe, Environment.GetEnvironmentVariable("ZSIM_S1ARGS") ?? ""))
            using (var a = new RawClient(srv.port, true))
            using (var b = new RawClient(srv.port, true)) {
                string obj = Program.RandomBase64(rng, 4000);
                var m = Msg("send_object", 1, 1, 1); m["object"] = obj; a.Send(m);
                JObject sent = a.Expect("sent_object", 3000);
                b.Send(Msg("recv_object", 1, 1, 2));
                JObject got = b.Expect("got_object", 3000);
                string detail;
                if (got != null) detail = (string)got["object"] == obj ? "arrived at once, intact" : "arrived CORRUPTED";
                else {
                    int extra = 0;
                    for (; extra < 40 && got == null; extra++) {
                        b.Send(new JObject { { "type", "ping" } });
                        got = b.Expect("got_object", 300);
                    }
                    detail = got == null ? "never arrived" : "did not arrive until " + extra + " more server replies pushed it out";
                }
                if (Environment.GetEnvironmentVariable("ZSIM_S1ARGS") != null)
                    lock (srv.log)
                        foreach (var ln in srv.log.ToString().Split('\n'))
                            Console.WriteLine(ln.Length > 140 ? ln.Substring(0, 140) + "..." : ln);
                Result("S1", got != null && detail.StartsWith("arrived at once"),
                       "4000-byte object, receiver sends nothing else: " + detail
                       + (sent == null ? " (sender got no reply!)" : ""));
            }

            // S2: objects above 4096 bytes but within the server's own limit (-O, default 8192).
            using (var srv = new ServerProc(exe, ""))
            using (var a = new RawClient(srv.port, true))
            using (var b = new RawClient(srv.port, true)) {
                string obj = Program.RandomBase64(rng, 6000);
                var m = Msg("send_object", 2, 2, 1); m["object"] = obj; a.Send(m);
                JObject sent = a.Expect("sent_object", 3000);
                b.Send(Msg("recv_object", 2, 2, 2));
                JObject got = b.Expect("got_object", 3000);
                bool ok = sent != null && (bool)sent["accepted"] && got != null && (string)got["object"] == obj;
                string why = sent == null ? "server dropped the sender (" + LastError(srv) + ")"
                    : ok ? "accepted and delivered intact" : "not delivered intact";
                Result("S2", ok, "6000-byte object with default -O 8192: " + why);
            }

            // S3: receiver stops reading while the server writes ~1 MB of objects (back-pressure).
            using (var srv = new ServerProc(exe, ""))
            using (var a = new RawClient(srv.port, true)) {
                const int N = 240;
                var payloads = new string[N];
                int accepted = 0;
                for (int k = 0; k < N; k++) {
                    payloads[k] = Program.RandomBase64(rng, 4000);
                    var m = Msg("send_object", k, 50, k); m["object"] = payloads[k]; a.Send(m);
                    JObject r = a.Expect("sent_object", 3000);
                    if (r != null && (bool)r["accepted"]) accepted++;
                }
                using (var b = new RawClient(srv.port, true, 2, 4096)) {
                    b.read_gate.Reset();
                    for (int k = 0; k < N; k++) b.Send(Msg("recv_object", k, 50, k));
                    Thread.Sleep(2000);
                    b.read_gate.Set();
                    int good = 0, bad = 0, missing = 0;
                    for (int k = 0; k < N; k++) {
                        JObject g = b.Expect("got_object", 5000);
                        if (g == null) { missing = N - k; break; }
                        if ((int)g["cookie"] == k && (string)g["object"] == payloads[k]) good++; else bad++;
                    }
                    Result("S3", accepted == N && good == N,
                           string.Format("{0} objects (~1 MB) to a receiver that pauses reading: {1} intact, {2} wrong, {3} missing{4}",
                                         N, good, bad, missing, b.closed ? "; connection broke" : ""));
                }
            }

            // S4: zlib header / sync-flush marker arriving in their own TCP segments.
            using (var srv = new ServerProc(exe, "")) {
                string outcome = "";
                bool all = true;
                using (var c = new RawClient(srv.port, true)) {
                    c.SendSplit(new JObject { { "type", "ping" } }, b => new[] { 2 }, 300);
                    bool ok = c.Expect("pong", 3000) != null;
                    all &= ok; outcome += "header alone: " + (ok ? "ok" : "server hung up");
                }
                using (var c = new RawClient(srv.port, true)) {
                    c.Send(new JObject { { "type", "ping" } });
                    c.Expect("pong", 3000);
                    c.SendSplit(new JObject { { "type", "ping" } }, b => new[] { b.Length - 4 }, 300);
                    bool ok = c.Expect("pong", 3000) != null;
                    all &= ok; outcome += "; sync marker alone: " + (ok ? "ok" : "server hung up");
                }
                Result("S4", all, "compressed bytes split across TCP segments: " + outcome);
            }

            // S5: server is killed (not shut down); the map must survive via autosave.
            if (!skip_slow) {
                string file = Path.Combine(Path.GetTempPath(), "zsim-map-" + Guid.NewGuid().ToString("N") + ".json");
                int got_joules = -1;
                var channel_errors = new List<string>();
                using (var srv = new ServerProc(exe, "-s \"" + file + "\""))
                using (var a = new RawClient(srv.port, true, 3)) {
                    var m = Msg("send_joules", 3, 3, 1); m["joules"] = 500; a.Send(m);
                    a.Expect("sent_joules", 3000);
                    Put(a, "keep", "Liquid", WATER, 7.5, 300);
                    Thread.Sleep(65000);
                    srv.Kill();
                }
                using (var srv = new ServerProc(exe, "-s \"" + file + "\""))
                using (var b = new RawClient(srv.port, true, 3)) {
                    var m = Msg("recv_joules", 3, 3, 1); m["max_joules"] = 1000; b.Send(m);
                    JObject r = b.Expect("got_joules", 3000);
                    if (r != null) got_joules = (int)r["joules"];
                    Check(channel_errors, "channel", Take(b, "keep", "Liquid"), WATER, 7.5, 300);
                }
                foreach (string f in new[] { file, file + "~", file + "^" }) try { File.Delete(f); } catch { }
                Result("S5", got_joules == 500 && channel_errors.Count == 0,
                       "500 J and 7.5 kg in a channel stored, server killed after 65 s, restarted: " + got_joules
                       + " J recovered, channel " + (channel_errors.Count == 0 ? "recovered" : string.Join(", ", channel_errors)));
            }
            else Console.WriteLine("S5   SKIP  (--fast)");

            // S6: regression - protocol v0 client, no compression; energy cap and packet merging.
            using (var srv = new ServerProc(exe, ""))
            using (var c = new RawClient(srv.port, false, 0)) {
                var errors = new List<string>();
                if (c.handshake_reply == null || (string)c.handshake_reply["type"] != "auth_ok") errors.Add("no auth_ok");
                var m = Msg("send_joules", 9, 9, 1); m["joules"] = 12000; c.Send(m);
                JObject r = c.Expect("sent_joules", 3000);
                if (r == null || (int)r["spare"] != 2000) errors.Add("spare " + (r == null ? "?" : r["spare"].ToString()));
                m = Msg("recv_joules", 9, 9, 2); m["max_joules"] = 20000; c.Send(m);
                r = c.Expect("got_joules", 3000);
                if (r == null || (int)r["joules"] != 10000) errors.Add("joules " + (r == null ? "?" : r["joules"].ToString()));
                foreach (var t in new[] { 300.0, 400.0 }) {
                    m = Msg("send_packet", 9, 9, 3); m["phase"] = "Gas";
                    m["packet"] = new JObject { { "element", -1528777920 }, { "mass", 0.6 }, { "temperature", t } };
                    c.Send(m);
                    r = c.Expect("sent_packet", 3000);
                    if (r == null || !(bool)r["accepted"]) errors.Add("packet rejected");
                }
                var expect = new[] { new[] { 1.0, 340.0 }, new[] { 0.2, 400.0 } };
                foreach (var e in expect) {
                    m = Msg("recv_packet", 9, 9, 4); m["phase"] = "Gas"; c.Send(m);
                    r = c.Expect("got_packet", 3000);
                    JToken p = r == null ? null : r["packet"];
                    if (p == null || p.Type != JTokenType.Object
                        || Math.Abs((double)p["mass"] - e[0]) > 1e-4 || Math.Abs((double)p["temperature"] - e[1]) > 1e-2)
                        errors.Add("packet " + (p == null ? "?" : p.ToString(Formatting.None)));
                }
                m = Msg("recv_packet", 9, 9, 5); m["phase"] = "Gas"; c.Send(m);
                r = c.Expect("got_packet", 3000);
                if (r == null || r["packet"].Type != JTokenType.Null) errors.Add("expected empty");
                Result("S6", errors.Count == 0, "v0 uncompressed client, energy cap 10000 J, gas merge 0.6+0.6 kg -> 1.0 kg@340 K + 0.2 kg@400 K"
                       + (errors.Count == 0 ? "" : ": " + string.Join(", ", errors)));
            }

            // S7: the mod's own Network class, two "worlds", offset mode (-o).
            using (var srv = new ServerProc(exe, "-o")) {
                var A = new Network(); var B = new Network();
                A.connect("127.0.0.1", (ushort)srv.port); B.connect("127.0.0.1", (ushort)srv.port);
                Program.WaitFor(() => Program.Active(A) && Program.Active(B), 5000);
                A.register_local_device(5, 6, "JoulesSender");
                B.register_local_device(5, 5, "JoulesRecver");
                bool linked = Program.WaitFor(() => A.remote_device_exists(5, 6, "JoulesRecver")
                                                    && B.remote_device_exists(5, 5, "JoulesSender"), 5000);
                JObject m = Network.make_message("send_joules", 5, 6); m["joules"] = 700; A.send_message(m);
                JObject sent = null;
                Program.WaitFor(() => (sent = A.get_message_for("sent_joules", 5, 6)) != null, 3000);
                m = Network.make_message("recv_joules", 5, 5); m["max_joules"] = 1000; B.send_message(m);
                JObject got = null;
                Program.WaitFor(() => (got = B.get_message_for("got_joules", 5, 5)) != null, 3000);
                int j = got == null ? -1 : (int)got["joules"];
                Result("S7", linked && sent != null && j == 700,
                       string.Format("mod Network class, offset mode: buildings linked={0}, 700 J sent -> {1} J received", linked, j));
                A.connect(null, 0); B.connect(null, 0);
            }

            // S8: named channels: shared by everyone, one stock per element,
            // filtered on the way out, separate from coordinate traffic.
            using (var srv = new ServerProc(exe, ""))
            using (var a = new RawClient(srv.port, true, 3))
            using (var b = new RawClient(srv.port, true, 3)) {
                var errors = new List<string>();
                if (a.handshake_reply == null || (string)a.handshake_reply["type"] != "auth_ok") errors.Add("v3 handshake refused");
                var germs = new JObject { { "id", 0 }, { "count", 1000 } };
                foreach (var put in new[] {
                        Put(a, "水-1", "Liquid", WATER, 10, 300, germs),
                        Put(a, "水-1", "Liquid", WATER, 10, 360, germs),
                        Put(a, "水-1", "Liquid", ETHANOL, 5, 280),
                        Put(a, "水-1", "Gas", OXYGEN, 1, 300) })
                    if (put == null || !(bool)put["accepted"]) errors.Add("deposit refused");
                if (!Empty(Take(b, null, "Liquid"))) errors.Add("channel leaked into coordinates");
                if (!Empty(Take(b, "other", "Liquid"))) errors.Add("other channel not empty");
                Check(errors, "ethanol by filter", Take(b, "水-1", "Liquid", ETHANOL), ETHANOL, 5, 280);
                Check(errors, "water 1", Take(b, "水-1", "Liquid"), WATER, 10, 330, 1000);
                Check(errors, "water 2 (by the depositor)", Take(a, "水-1", "Liquid"), WATER, 10, 330, 1000);
                if (!Empty(Take(b, "水-1", "Liquid"))) errors.Add("liquid not used up");
                Check(errors, "oxygen", Take(b, "水-1", "Gas"), OXYGEN, 1, 300);
                Result("S8", errors.Count == 0,
                       "channel: 10 kg@300 K + 10 kg@360 K water, 5 kg ethanol, 1 kg oxygen in; out by filter, merged, from both clients"
                       + (errors.Count == 0 ? "" : ": " + string.Join(", ", errors)));
            }

            // S9: a saved map with channels loads, next to coordinate data.
            {
                string file = Path.Combine(Path.GetTempPath(), "zsim-map-" + Guid.NewGuid().ToString("N") + ".json");
                File.WriteAllText(file, "{\"4,4\":{\"energy\":250},\"channels\":{\"saved\":{\"liquid\":{\""
                                  + WATER + "\":{\"mass\":1000000000.0,\"temperature\":300.0,\"germs\":null}}}}}");
                var errors = new List<string>();
                using (var srv = new ServerProc(exe, "-s \"" + file + "\""))
                using (var c = new RawClient(srv.port, true, 3)) {
                    if ((string)c.handshake_reply?["type"] != "auth_ok") errors.Add("v3 handshake refused");
                    else {
                        Check(errors, "channel", Take(c, "saved", "Liquid", WATER), WATER, 10, 300);
                        var m = Msg("recv_joules", 4, 4, 1); m["max_joules"] = 1000; c.Send(m);
                        JObject r = c.Expect("got_joules", 3000);
                        if (r == null || (int)r["joules"] != 250) errors.Add("energy " + (r == null ? "?" : r["joules"].ToString()));
                    }
                }
                foreach (string f in new[] { file, file + "~", file + "^" }) try { File.Delete(f); } catch { }
                Result("S9", errors.Count == 0, "map file with a 1e9 kg channel and 250 J at 4,4 loads"
                       + (errors.Count == 0 ? "" : ": " + string.Join(", ", errors)));
            }

            // S10: bad channel names and nonsense packets are refused; version 4 is
            // too new; a 32-character name is fine.
            using (var srv = new ServerProc(exe, "")) {
                var errors = new List<string>();
                var bad = new[] { "", new string('x', 33), " pad", "a\u0001b" };
                foreach (string name in bad) {
                    using (var c = new RawClient(srv.port, true, 3)) {
                        JObject r = Put(c, name, "Liquid", WATER, 1, 300);
                        if (r != null || !Program.WaitFor(() => c.closed, 3000))
                            errors.Add("accepted channel " + JsonConvert.ToString(name));
                    }
                }
                using (var c = new RawClient(srv.port, true, 3)) {
                    if (Put(c, "c", "Liquid", WATER, 0, 300) != null) errors.Add("accepted 0 kg");
                }
                using (var c = new RawClient(srv.port, true, 3)) {
                    if (Put(c, null, "Solid", ROCK, 1, 300) != null) errors.Add("accepted a solid packet without a channel");
                }
                foreach (var heat in new[] {
                        new JObject { { "type", "send_heat" }, { "kdtu", 10 } },
                        new JObject { { "type", "send_heat" }, { "channel", "h" }, { "kdtu", 0 } },
                        new JObject { { "type", "send_heat" }, { "channel", "h" }, { "kdtu", -5 } },
                        new JObject { { "type", "send_heat" }, { "channel", "h" }, { "kdtu", 1e10 } },
                        new JObject { { "type", "send_heat" }, { "channel", "h" }, { "kdtu", "lots" } },
                        new JObject { { "type", "recv_heat" }, { "channel", "h" }, { "max_kdtu", -1 } } }) {
                    using (var c = new RawClient(srv.port, true, 3)) {
                        heat["x"] = 1; heat["y"] = 1; heat["cookie"] = 1;
                        c.Send(heat);
                        if (c.Expect(heat["type"].ToString() == "send_heat" ? "sent_heat" : "got_heat", 1500) != null
                            || !Program.WaitFor(() => c.closed, 3000))
                            errors.Add("accepted " + heat.ToString(Formatting.None));
                    }
                }
                using (var c = new RawClient(srv.port, true, 3)) {
                    JObject r = Put(c, new string('频', 32), "Liquid", WATER, 1, 300);
                    if (r == null || !(bool)r["accepted"]) errors.Add("refused a 32-character name");
                }
                using (var c = new RawClient(srv.port, true, 4)) {
                    if (c.handshake_reply == null || (string)c.handshake_reply["what"] != "version_too_new")
                        errors.Add("version 4: " + (c.handshake_reply == null ? "no reply" : c.handshake_reply.ToString(Formatting.None)));
                }
                Result("S10", errors.Count == 0,
                       "4 bad channel names, a 0 kg packet, a solid packet off channels and 6 bad heat messages refused (connection dropped), 32-char name ok, v4 too new"
                       + (errors.Count == 0 ? "" : ": " + string.Join(", ", errors)));
            }

            // S11: solids and items in a channel: chunks merge per element and
            // come out at most 20 kg at a time; items come out oldest first, or
            // the oldest with a given tag; list_channel tells what is there.
            using (var srv = new ServerProc(exe, ""))
            using (var a = new RawClient(srv.port, true, 3))
            using (var b = new RawClient(srv.port, true, 3)) {
                var errors = new List<string>();
                var item_rng = new Random(11);
                if (Put(a, "box", "Solid", ROCK, 15, 300)?["accepted"]?.Value<bool>() != true
                    || Put(a, "box", "Solid", ROCK, 15, 400)?["accepted"]?.Value<bool>() != true)
                    errors.Add("solid deposit refused");
                var items = new[] { "Egg", "Ore", "Egg" }.Select(tag => new JObject {
                        { "tag", tag }, { "data", Program.RandomBase64(item_rng, 200) } }).ToList();
                foreach (JObject item in items) {
                    var m = Msg("send_object", 1, 1, 1);
                    m["channel"] = "box"; m["tag"] = item["tag"]; m["object"] = item["data"];
                    a.Send(m);
                    JObject r = a.Expect("sent_object", 3000);
                    if (r == null || !(bool)r["accepted"]) errors.Add("item deposit refused");
                }
                var list = Msg("list_channel", -1, 123456, 9); list["channel"] = "box";
                b.Send(list);
                JObject contents = b.Expect("channel_contents", 3000)?["contents"] as JObject;
                string expected = "{\"energy\":0,\"heat\":0.0,\"gas\":{\"total\":0,\"items\":[]},\"liquid\":{\"total\":0,\"items\":[]},"
                    + "\"solid\":{\"total\":1,\"items\":[{\"element\":" + ROCK + ",\"mass\":30.0,\"temperature\":350.0}]},"
                    + "\"objects\":{\"total\":2,\"items\":[{\"tag\":\"Egg\",\"count\":2},{\"tag\":\"Ore\",\"count\":1}]}}";
                if (contents == null || !JToken.DeepEquals(contents, JObject.Parse(expected)))
                    errors.Add("contents " + (contents == null ? "missing" : contents.ToString(Formatting.None)));
                Check(errors, "rock 1", Take(b, "box", "Solid"), ROCK, 20, 350);
                Check(errors, "rock 2", Take(b, "box", "Solid", ROCK), ROCK, 10, 350);
                if (!Empty(Take(b, "box", "Solid"))) errors.Add("solid not used up");
                Func<string, JToken> take_item = tag => {
                    var m = Msg("recv_object", 2, 2, 2); m["channel"] = "box";
                    if (tag != null) m["tag"] = tag;
                    b.Send(m);
                    return b.Expect("got_object", 3000)?["object"];
                };
                foreach (var want in new[] { Tuple.Create("Ore", 1), Tuple.Create((string)null, 0),
                                             Tuple.Create((string)null, 2), Tuple.Create((string)null, -1) }) {
                    JToken got = take_item(want.Item1);
                    bool ok = want.Item2 < 0 ? got != null && got.Type == JTokenType.Null
                        : got != null && (string)got == (string)items[want.Item2]["data"];
                    if (!ok) errors.Add("item " + (want.Item1 ?? "any") + " -> " + (got == null ? "no reply" : got.ToString(Formatting.None).Substring(0, Math.Min(20, got.ToString(Formatting.None).Length))));
                }
                b.Send(list);
                contents = b.Expect("channel_contents", 3000)?["contents"] as JObject;
                if (contents == null || (int)contents["solid"]["total"] != 0 || (int)contents["objects"]["total"] != 0)
                    errors.Add("not empty after: " + (contents == null ? "missing" : contents.ToString(Formatting.None)));
                Result("S11", errors.Count == 0,
                       "15 kg@300 K + 15 kg@400 K solid in, out as 20 + 10 kg@350 K; items Egg, Ore, Egg out by tag then oldest first; list_channel right before and after"
                       + (errors.Count == 0 ? "" : ": " + string.Join(", ", errors)));
            }

            // S12: power and heat in a channel: shared, no limit, and no more
            // comes out than went in. Power still works by coordinates too.
            using (var srv = new ServerProc(exe, ""))
            using (var a = new RawClient(srv.port, true, 3))
            using (var b = new RawClient(srv.port, true, 3)) {
                var errors = new List<string>();
                Func<RawClient, string, JObject, string, JObject> ask = (c, type, m, reply) => {
                    m["type"] = type; m["x"] = 3; m["y"] = 3; m["cookie"] = 5;
                    c.Send(m);
                    return c.Expect(reply, 3000);
                };
                for (int i = 0; i < 3; i++) {
                    JObject r = ask(a, "send_joules", new JObject { { "channel", "grid" }, { "joules", 20000 } }, "sent_joules");
                    if (r == null || (int)r["spare"] != 0) errors.Add("joules deposit " + (r == null ? "no reply" : r.ToString(Formatting.None)));
                }
                JObject coord = ask(a, "send_joules", new JObject { { "joules", 20000 } }, "sent_joules");
                if (coord == null || (int)coord["spare"] != 10000) errors.Add("coordinates no longer capped at 10000 J");
                foreach (double kdtu in new[] { 150.5, 49.5 }) {
                    JObject r = ask(a, "send_heat", new JObject { { "channel", "grid" }, { "kdtu", kdtu } }, "sent_heat");
                    if (r == null || !(bool)r["accepted"]) errors.Add("heat deposit refused");
                }
                var list = new JObject { { "channel", "grid" } };
                JObject contents = ask(b, "list_channel", list, "channel_contents")?["contents"] as JObject;
                if (contents == null || (long)contents["energy"] != 60000 || Math.Abs((double)contents["heat"] - 200) > 1e-9)
                    errors.Add("contents " + (contents == null ? "missing" : contents.ToString(Formatting.None)));
                int got1 = (int?)ask(b, "recv_joules", new JObject { { "channel", "grid" }, { "max_joules", 50000 } }, "got_joules")?["joules"] ?? -1;
                int got2 = (int?)ask(b, "recv_joules", new JObject { { "channel", "grid" }, { "max_joules", 50000 } }, "got_joules")?["joules"] ?? -1;
                double heat1 = (double?)ask(b, "recv_heat", new JObject { { "channel", "grid" }, { "max_kdtu", 120 } }, "got_heat")?["kdtu"] ?? -1;
                double heat2 = (double?)ask(b, "recv_heat", new JObject { { "channel", "grid" }, { "max_kdtu", 120 } }, "got_heat")?["kdtu"] ?? -1;
                double heat3 = (double?)ask(b, "recv_heat", new JObject { { "channel", "grid" }, { "max_kdtu", 0 } }, "got_heat")?["kdtu"] ?? -1;
                if (got1 != 50000 || got2 != 10000) errors.Add(string.Format("joules out {0} + {1}", got1, got2));
                if (Math.Abs(heat1 - 120) > 1e-9 || Math.Abs(heat2 - 80) > 1e-9 || heat3 != 0)
                    errors.Add(string.Format("heat out {0} + {1} + {2}", heat1, heat2, heat3));
                contents = ask(b, "list_channel", list, "channel_contents")?["contents"] as JObject;
                if (contents == null || (long)contents["energy"] != 0 || (double)contents["heat"] != 0)
                    errors.Add("not empty after: " + (contents == null ? "missing" : contents.ToString(Formatting.None)));
                Result("S12", errors.Count == 0,
                       "3 x 20 kJ and 150.5 + 49.5 kDTU in; out as 50 + 10 kJ and 120 + 80 + 0 kDTU; coordinates still capped at 10 kJ"
                       + (errors.Count == 0 ? "" : ": " + string.Join(", ", errors)));
            }
        }

        static string LastError(ServerProc srv) {
            string[] lines;
            lock (srv.log) lines = srv.log.ToString().Split('\n');
            for (int i = lines.Length - 1; i >= 0; i--)
                if (lines[i].Contains("ERROR")) return lines[i].Trim();
            return "no error logged";
        }

        static void Result(string id, bool pass, string detail) { Program.Result(id, pass, detail); }
    }
}
