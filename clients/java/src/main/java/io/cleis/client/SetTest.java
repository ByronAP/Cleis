// Quick SET diagnostic
package io.cleis.client;

import javax.net.ssl.*;
import java.io.*;
import java.net.*;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import org.msgpack.core.*;

public class SetTest {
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
        System.err.println("TLS OK");

        OutputStream out = ssl.getOutputStream();
        DataInputStream in = new DataInputStream(ssl.getInputStream());
        ssl.setSoTimeout(5000);

        // Build SET payload: {key: "test_java_set", value: <binary>, ttl_seconds: 0, if_not_exists: false}
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(2);
        packer.packString("key"); packer.packString("test_java_set");
        packer.packString("value"); 
        byte[] val = new byte[16];
        Arrays.fill(val, (byte) 'A');
        packer.packBinaryHeader(val.length); packer.writePayload(val);

        packer.close();
        byte[] payload = packer.toByteArray();
        
        System.err.println("Payload size: " + payload.length + " bytes");
        // Print msgpack hex
        StringBuilder hex = new StringBuilder();
        for (byte b : payload) hex.append(String.format("%02X ", b));
        System.err.println("Payload hex: " + hex.toString().trim());

        Frame setFrame = new Frame(2, 0, Frame.CMD_SET, null, payload);
        byte[] encoded = setFrame.encode();
        System.err.println("Frame size: " + encoded.length + " bytes");

        out.write(encoded);
        out.flush();
        System.err.println("SET sent, waiting...");

        try {
            Frame resp = Frame.decode(in);
            System.err.println("SET Response: code=0x" + Integer.toHexString(resp.code) + " payload=" + resp.payload.length + " bytes");
        } catch (java.net.SocketTimeoutException e) {
            System.err.println("TIMEOUT: No SET response in 5s");
        }

        ssl.close();
    }
}
