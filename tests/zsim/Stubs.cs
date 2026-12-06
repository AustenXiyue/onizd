// Minimal stand-ins for the game types that Network.cs / ProtoReader.cs touch.
namespace ZTransport {
    static class Debug {
        public static bool verbose = System.Environment.GetEnvironmentVariable("ZSIM_VERBOSE") != null;
        public static void Log(object o) { if (verbose) System.Console.WriteLine("    [mod log] " + o); }
    }
    public static class Z {
        public static volatile int ping_interval = 0;
    }
}
namespace STRINGS {
    public static class ZTRANSPORT {
        public static class NETWORK {
            public static string GENERATE_MISSING_PASSED_UNKNOWN = "GENERATE MISSING: WAS PASSED AN UNKNOWN MESSAGE TYPE";
            public static string DEBUG_UNEXPECTED_TILE = "unexpected tile";
            public static string DEBUG_COOKIE_MISMATCH = "cookie mismatch";
            public static string UNABLE_TO_CONNECT = "Unable to connect: {REASON}";
            public static string RETRY_CONNECTION = "retry";
            public static string BAD_HANDSHAKE = "Bad handshake message";
            public static string CORRUPTED_MESSAGE = "Server sent a corrupted message";
            public static string CONNECTION_ERROR = "Connection error: {ERROR}";
            public static string SERVER_CLOSED_CONNECTION = "Server closed connection";
            public static string SERVER_CONNECTION_INTERRUPTED = "Server connection interrupted";
            public static string PROTOCOL_ERROR = "Protocol Error";
            public static string NOT_ZTRANSPORT_SERVER = "not a ZTransport server";
            public static string UPDATE_CLIENT = "update client";
            public static string UPDATE_SERVER = "update server";
        }
    }
}
