// Quick diagnostic — test raw TLS write to Cleis
package io.cleis.client;

import javax.net.ssl.*;
import java.io.*;
import java.net.*;
import java.security.cert.X509Certificate;

public class TlsTest {
    public static void main(String[] args) throws Exception {
        TrustManager[] trustAll = new TrustManager[] {
            new X509TrustManager() {
                public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
                public void checkClientTrusted(X509Certificate[] c, String a) {}
                public void checkServerTrusted(X509Certificate[] c, String a) {}
            }
        };
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, trustAll, new java.security.SecureRandom());

        Socket raw = new Socket();
        raw.setTcpNoDelay(true);
        raw.connect(new InetSocketAddress("localhost", 6380), 5000);
        SSLSocket ssl = (SSLSocket) ctx.getSocketFactory().createSocket(raw, "localhost", 6380, true);
        ssl.startHandshake();
        System.err.println("TLS handshake complete");

        OutputStream out = ssl.getOutputStream();
        DataInputStream in = new DataInputStream(ssl.getInputStream());

        // Build a simple PING frame
        byte[] payload = CleisClient.packMap(); // empty map
        Frame ping = new Frame(1, 0, Frame.CMD_PING, null, payload);
        byte[] encoded = ping.encode();

        System.err.println("Sending PING frame (" + encoded.length + " bytes)");
        // Print hex of frame
        StringBuilder hex = new StringBuilder();
        for (byte b : encoded) hex.append(String.format("%02X ", b));
        System.err.println("Frame hex: " + hex.toString().trim());

        out.write(encoded);
        out.flush();
        System.err.println("Flush complete, waiting for response...");

        // Read response with timeout
        ssl.setSoTimeout(5000);
        try {
            Frame resp = Frame.decode(in);
            System.err.println("Response: code=" + resp.code + " payload=" + resp.payload.length + " bytes");
        } catch (java.net.SocketTimeoutException e) {
            System.err.println("TIMEOUT: No response in 5s");
        }

        ssl.close();
    }
}
