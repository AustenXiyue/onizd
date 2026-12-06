// Server-side simulation: starts a real onizd.exe and talks to it over
// loopback TCP, either byte-for-byte (RawClient, for fault injection) or
// through the mod's own Network class.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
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
                using (var srv = new ServerProc(exe, "-s \"" + file + "\""))
                using (var a = new RawClient(srv.port, true)) {
                    var m = Msg("send_joules", 3, 3, 1); m["joules"] = 500; a.Send(m);
                    a.Expect("sent_joules", 3000);
                    Thread.Sleep(65000);
                    srv.Kill();
                }
                using (var srv = new ServerProc(exe, "-s \"" + file + "\""))
                using (var b = new RawClient(srv.port, true)) {
                    var m = Msg("recv_joules", 3, 3, 1); m["max_joules"] = 1000; b.Send(m);
                    JObject r = b.Expect("got_joules", 3000);
                    if (r != null) got_joules = (int)r["joules"];
                }
                foreach (string f in new[] { file, file + "~", file + "^" }) try { File.Delete(f); } catch { }
                Result("S5", got_joules == 500,
                       "500 J stored, server killed after 65 s, restarted: " + got_joules + " J recovered");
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
