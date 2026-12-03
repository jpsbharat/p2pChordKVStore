module com.p2p.chord {
    requires jdk.httpserver;

    exports com.p2p.chord;
    exports com.p2p.chord.client;
    exports com.p2p.chord.cluster;
    exports com.p2p.chord.http;
    exports com.p2p.chord.net;
    exports com.p2p.chord.ring;
    exports com.p2p.chord.tools;
}
