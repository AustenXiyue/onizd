// Local simulation of the ZTransport client network layer.
// The client code under test (Network.cs, ProtoReader.cs, PeekableStream.cs)
// is compiled in unchanged; only game types are stubbed (Stubs.cs).
// The peer is a mock onizd that speaks the same wire format (JSON lines,
// optional zlib stream with a sync flush per message).
//
// Run from onizd/tests/zsim (needs the game installed, see zsim.csproj):
//   dotnet build -c Release
//   bin\Release\net48\zsim.exe                    client tests (P*, N*)
//   bin\Release\net48\zsim.exe server <onizd.exe> [--fast]
//                                                 server tests (S*) against
//                                                 that build, e.g.
//                                                 ..\..\target\release\onizd.exe;
//                                                 --fast skips the slow S5
// Exit code = number of failed tests. ZSIM_VERBOSE=1 prints the mod's log.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using System.Threading;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Ionic.Zlib;

namespace ZTransport {

    // Server side of one mock connection.
    class MockConn {
        public TcpClient tcp;
        NetworkStream ns;
        bool compressed;
        ZlibStream zin, zout;
        MemoryStream zout_mem = new MemoryStream();
        Queue<byte> pending = new Queue<byte>();
        // > 0: behave like the current onizd, where at most `truncate`
        // compressed bytes leave per write and per flush, and the rest stays
        // queued inside zlib until later messages push it out.
        int truncate;

        public MockConn(TcpClient tcp, int truncate) {
            this.tcp = tcp; this.truncate = truncate;
            tcp.NoDelay = true;
            ns = tcp.GetStream();
        }

        string ReadRawLine() {
            var b = new List<byte>();
            while (true) {
                int c = ns.ReadByte();
                if (c < 0) return null;
                if (c == '\n') return Encoding.UTF8.GetString(b.ToArray());
                b.Add((byte)c);
            }
        }

        // `reply` picks the answer to the client's hello (null: auth_ok).
        public JObject Handshake(Func<JObject, JObject> reply = null) {
            JObject hello = JObject.Parse(ReadRawLine());
            compressed = (string)hello["compression"] == "Zlib";
            if (compressed) {
                zin = new ZlibStream(ns, CompressionMode.Decompress, true);
                zout = new ZlibStream(zout_mem, CompressionMode.Compress,
                                      CompressionLevel.BestCompression, true);
                zout.FlushMode = FlushType.Sync;
            }
            Send((reply == null ? null : reply(hello)) ?? new JObject { { "type", "auth_ok" } });
            return hello;
        }

        public void Send(JObject m) {
            byte[] b = Encoding.UTF8.GetBytes(m.ToString(Formatting.None) + "\n");
            if (!compressed) { ns.Write(b, 0, b.Length); return; }
            zout.Write(b, 0, b.Length);   // sync-flushed per write
            foreach (byte x in zout_mem.ToArray()) pending.Enqueue(x);
            zout_mem.SetLength(0);
            int n = truncate > 0 ? Math.Min(pending.Count, 2 * truncate) : pending.Count;
            byte[] o = new byte[n];
            for (int i = 0; i < n; i++) o[i] = pending.Dequeue();
            ns.Write(o, 0, n);
        }

        public JObject Recv() {
            var b = new List<byte>();
            while (true) {
                int c = compressed ? zin.ReadByte() : ns.ReadByte();
                if (c < 0) return null;
                if (c == '\n') return JObject.Parse(Encoding.UTF8.GetString(b.ToArray()));
                b.Add((byte)c);
            }
        }

        // Answer pings until the client goes away.
        public void ServeUntilClosed(Action<JObject> on_message = null) {
            while (true) {
                JObject m = Recv();
                if (m == null) return;
                if ((string)m["type"] == "ping") Send(new JObject { { "type", "pong" } });
                else if (on_message != null) on_message(m);
            }
        }

        public void Close() { tcp.Close(); }
    }

    class MockServer : IDisposable {
        TcpListener listener;
        public int port;
        volatile bool stopping;

        public MockServer(Action<MockConn, int> handler, int truncate = 0) {
            listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            port = ((IPEndPoint)listener.LocalEndpoint).Port;
            new Thread(() => {
                int index = 0;
                while (!stopping) {
                    TcpClient c;
                    try { c = listener.AcceptTcpClient(); } catch { return; }
                    int my_index = index++;
                    new Thread(() => {
                        try { handler(new MockConn(c, truncate), my_index); }
                        catch (Exception e) { Debug.Log("[mock] " + e.GetType().Name + ": " + e.Message); }
                    }) { IsBackground = true }.Start();
                }
            }) { IsBackground = true }.Start();
        }

        public void Dispose() { stopping = true; listener.Stop(); }
    }

    // Hands out bytes in chunks of random size, like TCP segments.
    class ChunkStream : Stream {
        byte[] data; int pos; Random rng; int max_chunk;
        public ChunkStream(byte[] data, int seed, int max_chunk) {
            this.data = data; rng = new Random(seed); this.max_chunk = max_chunk;
        }
        public override int Read(byte[] b, int o, int c) {
            int n = Math.Min(Math.Min(c, rng.Next(1, max_chunk + 1)), data.Length - pos);
            Array.Copy(data, pos, b, o, n); pos += n; return n;
        }
        public override bool CanRead { get { return true; } }
        public override bool CanSeek { get { return false; } }
        public override bool CanWrite { get { return false; } }
        public override long Length { get { return data.Length; } }
        public override long Position { get; set; }
        public override void Flush() { }
        public override long Seek(long a, SeekOrigin b) { throw new NotSupportedException(); }
        public override void SetLength(long v) { throw new NotSupportedException(); }
        public override void Write(byte[] b, int o, int c) { throw new NotSupportedException(); }
    }

    static class Program {
        internal static int failures = 0;
        static List<string> report = new List<string>();

        internal static void Result(string id, bool pass, string detail) {
            if (!pass) failures++;
            string line = string.Format("{0,-4} {1,-5} {2}", id, pass ? "PASS" : "FAIL", detail);
            report.Add(line);
            Console.WriteLine(line);
        }

        internal static bool WaitFor(Func<bool> cond, int ms) {
            var sw = Stopwatch.StartNew();
            while (sw.ElapsedMilliseconds < ms) { if (cond()) return true; Thread.Sleep(20); }
            return cond();
        }

        internal static T Field<T>(Network n, string name) {
            return (T)typeof(Network).GetField(name, BindingFlags.NonPublic | BindingFlags.Instance).GetValue(n);
        }
        internal static bool Active(Network n) { return Field<bool>(n, "connection_active"); }

        internal static string RandomBase64(Random rng, int raw_len) {
            byte[] b = new byte[raw_len]; rng.NextBytes(b); return Convert.ToBase64String(b);
        }

        // A realistic mix of server->client lines: registrations, packet and
        // object responses (objects up to the 4096-byte protocol maximum).
        static List<string> MakeLines(int seed, int count) {
            var rng = new Random(seed);
            var lines = new List<string>();
            for (int i = 0; i < count; i++) {
                JObject m;
                switch (i % 4) {
                    case 0: m = new JObject { { "type", "registered" }, { "x", i }, { "y", -i }, { "what", "GasSender" } }; break;
                    case 1: m = new JObject { { "type", "got_joules" }, { "x", i }, { "y", 7 }, { "joules", rng.Next(10000) }, { "cookie", i } }; break;
                    case 2: m = new JObject { { "type", "got_packet" }, { "x", i }, { "y", 3 }, { "phase", "Gas" }, { "cookie", i },
                                              { "packet", new JObject { { "element", -1528777920 }, { "mass", 0.25 }, { "temperature", 300.5 } } } }; break;
                    default: m = new JObject { { "type", "got_object" }, { "x", i }, { "y", 9 }, { "cookie", i },
                                               { "object", RandomBase64(rng, rng.Next(1, 4097)) } }; break;
                }
                lines.Add(m.ToString(Formatting.None));
            }
            return lines;
        }

        internal static byte[] CompressPerLine(List<string> lines) {
            var mem = new MemoryStream();
            using (var z = new ZlibStream(mem, CompressionMode.Compress, CompressionLevel.BestCompression, true)) {
                z.FlushMode = FlushType.Sync;
                foreach (string l in lines) { byte[] b = Encoding.UTF8.GetBytes(l + "\n"); z.Write(b, 0, b.Length); }
            }
            return mem.ToArray();
        }

        static void ReaderTest(string id, string name, bool compressed) {
            int bad = 0, total = 0; string first = null;
            for (int seed = 1; seed <= 20; seed++) {
                List<string> lines = MakeLines(seed, 200);
                byte[] bytes = compressed ? CompressPerLine(lines)
                    : Encoding.UTF8.GetBytes(string.Join("\n", lines) + "\n");
                var reader = new ProtoReader(new ChunkStream(bytes, seed, 700), compressed);
                foreach (string expected in lines) {
                    total++;
                    string got;
                    try { got = reader.ReadLine(); }
                    catch (Exception e) { got = "<" + e.GetType().Name + ">"; }
                    if (got != expected) {
                        bad++;
                        if (first == null) first = got == null ? "<null>"
                            : (got.Length > 50 ? got.Substring(0, 50) + "..." : got).Replace("\0", "\\0");
                    }
                }
            }
            Result(id, bad == 0, string.Format("{0}: {1}/{2} lines wrong{3}", name, bad, total,
                                                first == null ? "" : "; first wrong line: " + first));
        }

        static void EofTest() {
            var lines = new List<string> { "{\"type\":\"pong\"}", "{\"type\":\"pong\"}" };
            var reader = new ProtoReader(new MemoryStream(CompressPerLine(lines)), true);
            string outcome;
            try {
                reader.ReadLine(); reader.ReadLine();
                string end = reader.ReadLine();
                outcome = end == null ? "null (clean EOF)" : "unexpected line";
            }
            catch (Exception e) { outcome = e.GetType().Name; }
            Result("P3", outcome.StartsWith("null"), "compressed stream ends: ReadLine() -> " + outcome);
        }

        static void Main(string[] args) {
            if (args.Length >= 1 && args[0] == "server") {
                ServerTests.Run(args);
                Console.WriteLine();
                Console.WriteLine(failures == 0 ? "ALL PASS" : failures + " FAILED");
                Environment.Exit(failures);
            }
            Console.WriteLine("ZTransport client network simulation");
            Console.WriteLine();

            ReaderTest("P1", "uncompressed, 20x200 mixed lines, random 1-700 byte reads", false);
            ReaderTest("P2", "zlib, 20x200 mixed lines, random 1-700 byte reads", true);
            EofTest();

            // N1: registration burst on connect (the server replays every registration).
            using (var srv = new MockServer((c, i) => {
                c.Handshake();
                for (int k = 0; k < 300; k++)
                    c.Send(new JObject { { "type", "registered" }, { "x", k }, { "y", 1000 + k * 37 }, { "what", "GasSender" } });
                c.ServeUntilClosed();
            })) {
                var n = new Network();
                n.connect("127.0.0.1", (ushort)srv.port);
                int found = 0;
                WaitFor(() => {
                    found = 0;
                    for (int k = 0; k < 300; k++) if (n.remote_device_exists(k, 1000 + k * 37, "GasSender")) found++;
                    return found == 300;
                }, 8000);
                string err = n.get_connection_error();
                Result("N1", found == 300 && err == null,
                       string.Format("300 registrations on connect: {0} seen, error={1}", found, err ?? "none"));
                n.connect(null, 0);
            }

            // N2/N3: a large object reaches the client.
            foreach (int truncate in new[] { 0, 256 }) {
                string payload = RandomBase64(new Random(42), 4096);
                using (var srv = new MockServer((c, i) => {
                    c.Handshake();
                    c.ServeUntilClosed(m => {
                        if ((string)m["type"] == "recv_object")
                            c.Send(new JObject { { "type", "got_object" }, { "x", m["x"] }, { "y", m["y"] },
                                                 { "cookie", m["cookie"] }, { "object", payload } });
                    });
                }, truncate)) {
                    var n = new Network();
                    n.connect("127.0.0.1", (ushort)srv.port);
                    WaitFor(() => Active(n), 5000);
                    n.send_message(Network.make_message("recv_object", 3, 4));
                    JObject got = null;
                    var ping = new JObject { { "type", "ping" } };
                    WaitFor(() => {
                        // other traffic, which is what pushes delayed bytes out of the current onizd
                        n.send_message(ping);
                        got = got ?? n.get_message_for("got_object", 3, 4);
                        return got != null;
                    }, 8000);
                    bool ok = got != null && (string)got["object"] == payload;
                    string id = truncate == 0 ? "N2" : "N3";
                    string how = truncate == 0 ? "server flushes fully" : "server emulates current onizd 256-byte flush limit";
                    Result(id, ok, string.Format("one 4096-byte object ({0}): {1}, error={2}", how,
                        got == null ? "never arrived" : (ok ? "arrived intact" : "arrived CORRUPTED"),
                        n.get_connection_error() ?? "none"));
                    n.connect(null, 0);
                }
            }

            // N4: after a reconnect, devices unregistered meanwhile must not still look linked.
            using (var srv = new MockServer((c, i) => {
                c.Handshake();
                if (i == 0) {
                    c.Send(new JObject { { "type", "registered" }, { "x", 5 }, { "y", 5 }, { "what", "GasSender" } });
                    Thread.Sleep(300);
                    c.Close();
                } else {
                    c.Send(new JObject { { "type", "registered" }, { "x", 6 }, { "y", 6 }, { "what", "GasSender" } });
                    c.ServeUntilClosed();
                }
            })) {
                var n = new Network();
                n.connect("127.0.0.1", (ushort)srv.port);
                bool saw_old = WaitFor(() => n.remote_device_exists(5, 5, "GasSender"), 5000);
                bool reconnected = WaitFor(() => n.remote_device_exists(6, 6, "GasSender"), 15000);
                bool stale = n.remote_device_exists(5, 5, "GasSender");
                Result("N4", saw_old && reconnected && !stale,
                       string.Format("reconnect: old device seen={0}, reconnected={1}, old device still 'linked'={2}",
                                     saw_old, reconnected, stale));
                n.connect(null, 0);
            }

            // N5: the made-up reply used while offline.
            {
                var n = new Network();
                JObject m = Network.make_message("send_object", 1, 2);
                m["object"] = "AAAA";
                n.send_message(m);
                JObject r = n.get_message_for("sent_object", 1, 2);
                bool ok = r != null && r["accepted"].Type == JTokenType.Boolean;
                Result("N5", ok, "offline send_object reply: accepted is " + (r == null ? "missing" : r["accepted"].Type.ToString()));
            }

            // N6: server closes a compressed connection normally.
            using (var srv = new MockServer((c, i) => {
                c.Handshake();
                if (i == 0) { Thread.Sleep(300); c.Close(); } else c.ServeUntilClosed();
            })) {
                var n = new Network();
                n.connect("127.0.0.1", (ushort)srv.port);
                string err = null;
                WaitFor(() => (err = n.get_connection_error()) != null, 4000);
                Result("N6", err == STRINGS.ZTRANSPORT.NETWORK.SERVER_CLOSED_CONNECTION,
                       "server closes compressed connection: client reports \"" + (err ?? "nothing") + "\"");
                n.connect(null, 0);
            }

            // N7: the player re-applies settings rapidly (each connect() closes the socket under the reader).
            {
                int rounds = 5, survived = 0;
                using (var srv = new MockServer((c, i) => {
                    c.Handshake();
                    c.Send(new JObject { { "type", "registered" }, { "x", 7 }, { "y", 7 }, { "what", "X" } });
                    c.ServeUntilClosed();
                })) {
                    var rng = new Random(7);
                    for (int r = 0; r < rounds; r++) {
                        var n = new Network();
                        for (int k = 0; k < 60; k++) { n.connect("127.0.0.1", (ushort)srv.port); Thread.Sleep(rng.Next(0, 15)); }
                        bool alive = WaitFor(() => Active(n) && n.remote_device_exists(7, 7, "X"), 12000);
                        if (alive && Field<Thread>(n, "read_thread").IsAlive) survived++;
                        n.connect(null, 0);
                    }
                }
                Result("N7", survived == rounds,
                       string.Format("60 rapid reconnects x{0}: network still working afterwards in {1}/{0} runs", rounds, survived));
            }

            // N8: a server from before channels refuses protocol 3; the client must
            // ask again at once as version 2 (channels off), and use channels with a
            // server that knows them.
            {
                var versions = new List<int>();
                using (var old_srv = new MockServer((c, i) => {
                    JObject hello = c.Handshake(h => (int)h["version"] > 2
                        ? new JObject { { "type", "handshake_error" }, { "what", "version_too_new" },
                                        { "supported_versions", new JArray(0, 1, 2) } }
                        : null);
                    lock (versions) versions.Add((int)hello["version"]);
                    if ((int)hello["version"] > 2) { c.Close(); return; }
                    c.ServeUntilClosed();
                }))
                using (var new_srv = new MockServer((c, i) => { c.Handshake(); c.ServeUntilClosed(); })) {
                    var n = new Network();
                    var sw = Stopwatch.StartNew();
                    n.connect("127.0.0.1", (ushort)old_srv.port);
                    bool old_ok = WaitFor(() => Active(n), 5000);
                    long old_ms = sw.ElapsedMilliseconds;
                    old_ok &= !n.channels_supported && n.get_connection_error() == null;
                    n.connect("127.0.0.1", (ushort)new_srv.port);
                    bool new_ok = WaitFor(() => Active(n) && n.channels_supported, 5000);
                    string seen;
                    lock (versions) seen = string.Join(",", versions);
                    Result("N8", old_ok && old_ms < 3000 && new_ok && seen == "3,2",
                           string.Format("old server: versions tried {0}, connected in {1} ms, channels={2}; new server: channels={3}",
                                         seen, old_ms, old_ok ? "off" : "?", new_ok ? "on" : "off"));
                    n.connect(null, 0);
                }
            }

            // N9: asking what a channel holds with no server gives an empty
            // answer right away (the tooltip then shows nothing), not an exception.
            {
                var n = new Network();
                bool ok = false;
                string detail = "no answer";
                try {
                    JObject m = Network.make_message("list_channel", -1, 4242);
                    m["channel"] = "box";
                    n.send_message(m);
                    JObject r = n.get_message_for("channel_contents", -1, 4242);
                    ok = r != null && r["contents"] != null && r["contents"].Type == JTokenType.Null;
                    if (r != null) detail = r.ToString(Formatting.None);
                }
                catch (Exception e) { detail = e.GetType().Name + ": " + e.Message; }
                Result("N9", ok, "list_channel while disconnected: " + detail);
            }

            // N10: heat messages while disconnected: a sender keeps its heat
            // (not accepted), a receiver gets none.
            {
                var n = new Network();
                string detail;
                bool ok = false;
                try {
                    JObject m = Network.make_message("send_heat", 8, 8);
                    m["channel"] = "h"; m["kdtu"] = 12.5;
                    n.send_message(m);
                    m = Network.make_message("recv_heat", 9, 9);
                    m["channel"] = "h"; m["max_kdtu"] = 200;
                    n.send_message(m);
                    JObject sent = n.get_message_for("sent_heat", 8, 8);
                    JObject got = n.get_message_for("got_heat", 9, 9);
                    ok = sent != null && !(bool)sent["accepted"] && got != null && (float)got["kdtu"] == 0f;
                    detail = (sent == null ? "no sent_heat" : sent.ToString(Formatting.None)) + " "
                        + (got == null ? "no got_heat" : got.ToString(Formatting.None));
                }
                catch (Exception e) { detail = e.GetType().Name + ": " + e.Message; }
                Result("N10", ok, "heat while disconnected: " + detail);
            }

            Console.WriteLine();
            Console.WriteLine(failures == 0 ? "ALL PASS" : failures + " FAILED");
            Environment.Exit(failures);
        }
    }
}
