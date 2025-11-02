import java.util.*;
import java.io.*;

public class StudentNetworkSimulator extends NetworkSimulator {

    // static {
    //     try {
    //         PrintStream fileOut = new PrintStream(new FileOutputStream("SRTrace.txt"));
    //         System.setOut(fileOut);
    //     } catch (FileNotFoundException e) {
    //         e.printStackTrace();
    //     }
    // }


    // ------------------ BASIC SETUP ------------------
    public static final int BASE_SEQ = 0;
    private int winSize;               // sender-side window size
    private double timeout;            // retransmission timeout interval
    private int seqCap;                // max sequence number (wraps around)

    // ------------------ SENDER STATE (A) ------------------
    private int baseSeq;                              // first unACKed sequence number
    private int nextSeq;                              // next sequence number to assign
    private Map<Integer, Packet> flightBuffer;        // seq -> Packet; sent but not yet ACKed
    private Queue<Message> msgQueue;                  // messages waiting if window is full
    private Map<Integer, Double> sendClock;           // seq -> time sent (for RTT calc)
    private Map<Integer, Integer> dupAckCounter;      // track how many dup ACKs per seq

    // ------------------ RECEIVER STATE (B) ------------------
    private int recvExpect;                           // in-order sequence number expected
    private Map<Integer, Packet> recvCache;           // buffer out-of-order packets

    // ------------------ METRICS ------------------
    private int pktSent = 0;
    private int pktResent = 0;
    private int pktDelivered = 0;
    private int pktACKs = 0;
    private int pktCorrupt = 0;
    private double totalRTT = 0.0;
    private int rttSamples = 0;
    private double firstSend = -1.0;

    public StudentNetworkSimulator(int msgCount, double loss, double corrupt, double delay, int trace, int seed, int win, double rtxTime) {
        super(msgCount, loss, corrupt, delay, trace, seed);
        winSize = win;
        seqCap = 2 * win;
        timeout = rtxTime;
    }

    // ------------------ HELPER METHODS ------------------

    private int checksum(Packet pkt) {
        int check = pkt.getSeqnum() + pkt.getAcknum();
        for (char c : pkt.getPayload().toCharArray()) check += c;
        return check;
    }

    private int checksum(int seq, int ack, String data) {
        int check = seq + ack;
        for (char c : data.toCharArray()) check += c;
        return check;
    }

    private void sendPacket(Packet pkt, boolean isOriginal) {
        if (isOriginal) {
            pktSent++;
            sendClock.put(pkt.getSeqnum(), getTime());
            if (firstSend < 0) firstSend = getTime();
        } else {
            pktResent++;
        }

        stopTimer(A);
        toLayer3(A, pkt);
        startTimer(A, timeout);
    }

    private boolean inWindow(int x) {
        if (baseSeq <= x) return x < baseSeq + winSize;
        return x < (baseSeq + winSize) % seqCap || baseSeq + winSize > seqCap;
    }

    private void drainQueue() {
        while (!msgQueue.isEmpty() && flightBuffer.size() < winSize) {
            Message m = msgQueue.poll();
            Packet pkt = new Packet(nextSeq, 0, 0, m.getData());
            pkt.setChecksum(checksum(nextSeq, 0, m.getData()));
            flightBuffer.put(nextSeq, pkt);
            sendClock.put(nextSeq, getTime());
            toLayer3(A, pkt);
            pktSent++;
            if (firstSend < 0) firstSend = getTime();
            if (flightBuffer.size() == 1) startTimer(A, timeout);
            nextSeq = (nextSeq + 1) % seqCap;
        }
    }

    // ------------------ A LOGIC ------------------

    protected void aOutput(Message msg) {
        if (flightBuffer.size() < winSize) {
            Packet pkt = new Packet(nextSeq, 0, 0, msg.getData());
            pkt.setChecksum(checksum(nextSeq, 0, msg.getData()));
            flightBuffer.put(nextSeq, pkt);
            sendClock.put(nextSeq, getTime());
            toLayer3(A, pkt);
            pktSent++;
            if (firstSend < 0) firstSend = getTime();
            if (flightBuffer.size() == 1) startTimer(A, timeout);
            nextSeq = (nextSeq + 1) % seqCap;
        } else {
            msgQueue.add(msg);
            if (getTraceLevel() > 0)
                System.out.println("Sender buffer full. Message buffered: " + msg.getData());
        }
    }

    protected int getTraceLevel() {
        return traceLevel;
    }

    protected void aInput(Packet pkt) {
        if (pkt.getChecksum() != checksum(pkt)) {
            pktCorrupt++;
            if (getTraceLevel() > 0)
                System.out.println("aInput: Corrupted ACK detected.");
            return;
        }

        int ack = pkt.getAcknum();
        int span = (ack - baseSeq + seqCap) % seqCap;

        if (span > 0 && span <= winSize) {
            for (int i = 0; i < span; i++) {
                int s = (baseSeq + i) % seqCap;
                if (sendClock.containsKey(s)) {
                    totalRTT += getTime() - sendClock.get(s);
                    rttSamples++;
                }
                flightBuffer.remove(s);
                sendClock.remove(s);
                dupAckCounter.put(s, 0);
            }
            baseSeq = ack;
            stopTimer(A);
            if (!flightBuffer.isEmpty()) startTimer(A, timeout);
            drainQueue();
        } else {
            int count = dupAckCounter.getOrDefault(ack, 0) + 1;
            dupAckCounter.put(ack, count);
            if (getTraceLevel() > 0)
                System.out.println("aInput: Duplicate ACK for seq " + ack + ", count = " + count);

            if (count >= 3 && flightBuffer.containsKey(ack)) {
                sendPacket(flightBuffer.get(ack), false);
                dupAckCounter.put(ack, 0);
            }
        }
    }

    protected void aTimerInterrupt() {
        if (getTraceLevel() > 0)
            System.out.println("aTimerInterrupt: Resending base packet seq " + baseSeq);
        if (flightBuffer.containsKey(baseSeq)) {
            sendPacket(flightBuffer.get(baseSeq), false);
        }
    }

    protected void aInit() {
        baseSeq = BASE_SEQ;
        nextSeq = BASE_SEQ;
        flightBuffer = new HashMap<>();
        msgQueue = new LinkedList<>();
        sendClock = new HashMap<>();
        dupAckCounter = new HashMap<>();
    }

    // ------------------ B LOGIC ------------------

    protected void bInput(Packet pkt) {
        if (pkt.getChecksum() != checksum(pkt)) {
            pktCorrupt++;
            if (getTraceLevel() > 0)
                System.out.println("bInput: Corrupted packet dropped (seq=" + pkt.getSeqnum() + ")");
            return;
        }

        int seq = pkt.getSeqnum();
        if (seq == recvExpect) {
            toLayer5(pkt.getPayload());
            pktDelivered++;
            recvExpect = (recvExpect + 1) % seqCap;
            while (recvCache.containsKey(recvExpect)) {
                Packet buffered = recvCache.remove(recvExpect);
                toLayer5(buffered.getPayload());
                pktDelivered++;
                recvExpect = (recvExpect + 1) % seqCap;
            }
        } else {
            int offset = (seq - recvExpect + seqCap) % seqCap;
            if (offset < winSize && !recvCache.containsKey(seq)) {
                recvCache.put(seq, pkt);
                if (getTraceLevel() > 0)
                    System.out.println("bInput: Buffered out-of-order packet seq=" + seq);
            }
        }

        Packet ack = new Packet(0, recvExpect, 0);
        ack.setChecksum(checksum(0, recvExpect, ""));
        toLayer3(B, ack);
        pktACKs++;
    }

    protected void bInit() {
        recvExpect = BASE_SEQ;
        recvCache = new HashMap<>();
    }

    // ------------------ SIM FINISH ------------------

    protected void Simulation_done() {
        double avgRTT = rttSamples > 0 ? totalRTT / rttSamples : 0;
        double avgTime = pktDelivered > 0 ? (getTime() - firstSend) / pktDelivered : 0;
        double lostRatio = pktResent / (double)(pktSent + pktResent);
        double corruptRatio = pktCorrupt / (double)(pktSent + pktResent + pktACKs);

        System.out.println("\n\n===============STATISTICS=======================");
        System.out.println("Number of original packets transmitted by A:" + pktSent);
        System.out.println("Number of retransmissions by A:" + pktResent);
        System.out.println("Number of data packets delivered to layer 5 at B:" + pktDelivered);
        System.out.println("Number of ACK packets sent by B:" + pktACKs);
        System.out.println("Number of corrupted packets:" + pktCorrupt);
        System.out.println("Ratio of lost packets:" + lostRatio);
        System.out.println("Ratio of corrupted packets:" + corruptRatio);
        System.out.println("Average RTT:" + avgRTT);
        System.out.println("Average communication time:" + avgTime);
        System.out.println("==================================================");
        System.out.println("\nEXTRA:");
    }
}
