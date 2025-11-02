import java.util.*;
import java.io.*;

public class StudentNetworkSimulator extends NetworkSimulator {

    // static {
    //     try {
    //         PrintStream fileOut = new PrintStream(new FileOutputStream("Stop_And_WaitTrace.txt"));
    //         System.setOut(fileOut);
    //     } catch (FileNotFoundException e) {
    //         e.printStackTrace();
    //     }
    // }

    // Constants used in this simulation
    public static final int BASE_SEQ = 0;
    private final int winSize;            // sender window size
    private final double timeout;         // retransmission timer interval
    private final int seqModulo;          // maximum sequence number before wrapping

    // Counters for statistics
    private int pktCount;                 // original packets sent
    private int resendCount;              // retransmitted packets
    private int deliveryCount;            // packets delivered to B
    private int ackCount;                 // ACKs sent by B
    private int corruptCount;             // corrupted packets received

    // Time tracking for RTT and communication time
    ArrayList<Double> rttSamples;         // Round-trip times
    private final HashMap<Integer, Double> sendTimestamps; // When each pkt was sent

    ArrayList<Double> commDurations;      // End-to-end delays
    private final HashMap<Integer, Double> initSendTimestamps; // First send times

    // A-side buffers and control
    private Queue<Packet> queuePending;   // unsent packets
    private Queue<Packet> queueInTransit; // sent but unACKed packets
    private int nextOutSeq;               // next seq num to assign
    private int lastSeenAck;              // last ACK seen
    private boolean timerRunning;         // is timer active

    // B-side reception and buffering
    private HashMap<Integer, Packet> recvBuffer; // out-of-order buffer
    private int expectSeq;                // next expected seq
    private int upperBound;               // right edge of window

    public StudentNetworkSimulator(int nMsgs, double lossRate, double errorRate,
                                   double avgDelay, int debugLvl, int randSeed,
                                   int window, double rtxDelay) {
        super(nMsgs, lossRate, errorRate, avgDelay, debugLvl, randSeed);
        winSize = window;
        seqModulo = 2 * window;
        timeout = rtxDelay;

        pktCount = 0;
        resendCount = 0;
        deliveryCount = 0;
        ackCount = 0;
        corruptCount = 0;

        rttSamples = new ArrayList<>();
        commDurations = new ArrayList<>();
        sendTimestamps = new HashMap<>();
        initSendTimestamps = new HashMap<>();
    }

    // Handles the logic to send a packet from the front of a queue
    protected void sendOut(Queue<Packet> sourceQ) {
        if (sourceQ.isEmpty()) return;

        System.out.println("Packet sent by A with seq number " + sourceQ.peek().getSeqnum() + ", payload: " + sourceQ.peek().getPayload());
        toLayer3(0, sourceQ.peek());

        if (!timerRunning) {
            startTimer(0, timeout);
            timerRunning = true;
        }

        if (sourceQ.equals(queuePending)) {
            sendTimestamps.put(sourceQ.peek().getSeqnum(), getTime());
            initSendTimestamps.put(sourceQ.peek().getSeqnum(), getTime());
            queueInTransit.add(queuePending.poll());
            pktCount++;
        } else {
            sendTimestamps.remove(sourceQ.peek().getSeqnum());
            resendCount++;
        }
    }

    // Triggered when application on A sends a message
    protected void aOutput(Message msg) {
        System.out.println("Message received at A: " + msg.getData());
        Packet pkt = new Packet(nextOutSeq, -1, msg.getData().hashCode(), msg.getData());
        queuePending.add(pkt);

        if (queueInTransit.size() < winSize) {
            sendOut(queuePending);
        }

        nextOutSeq = (nextOutSeq + 1) % seqModulo;
    }

    // Triggered when ACK packet is received at A
    protected void aInput(Packet pkt) {
        int rawAck = pkt.getAcknum();
        int adjustedAck = rawAck;

        if (pkt.getSeqnum() == -1 && pkt.getPayload().equals("") && rawAck >= 0 && rawAck < seqModulo) {
            System.out.println("Packet received at A with ack number " + rawAck);

            if (timerRunning) {
                stopTimer(0);
                timerRunning = false;
            }

            if (rawAck == lastSeenAck) {
                System.out.println("Duplicate ack received, resend the next missing packet.");
                sendOut(queueInTransit);
            } else {
                if (rawAck < lastSeenAck) {
                    adjustedAck += seqModulo;
                }

                if (sendTimestamps.containsKey(rawAck - 1)) {
                    rttSamples.add(getTime() - sendTimestamps.get(rawAck - 1));
                }

                for (int i = 0; i < (adjustedAck - lastSeenAck); i++) {
                    queueInTransit.poll();
                    int seq = ((rawAck - 1 - i) % seqModulo + seqModulo) % seqModulo;
                    commDurations.add(getTime() - initSendTimestamps.get(seq));
                    sendOut(queuePending);
                }
            }
            lastSeenAck = rawAck;
        } else {
            System.out.println("Ack packet is corrupted!");
            corruptCount++;
        }
    }

    // Triggered when the timer on A expires
    protected void aTimerInterrupt() {
        System.out.println("Timeout, A resend the next missing packet.");
        if (timerRunning) {
            stopTimer(0);
            timerRunning = false;
        }
        sendOut(queueInTransit);
    }

    // Initialization routine for A-side logic
    protected void aInit() {
        queuePending = new LinkedList<>();
        queueInTransit = new LinkedList<>();
        nextOutSeq = 0;
        lastSeenAck = 0;
    }

    // Utility to send an ACK from B
    protected void sendAckFromB(int ackNum) {
        Packet ack = new Packet(-1, ackNum, -1);
        System.out.println("Packet sent by B with ack number " + ackNum);
        toLayer3(B, ack);
        ackCount++;
    }

    // Triggered when a packet is received on B
    protected void bInput(Packet pkt) {
        String data = pkt.getPayload();
        int pseq = pkt.getSeqnum();
        int calcChecksum = data.hashCode();

        if (pkt.getChecksum() != calcChecksum || pseq < 0 || pseq >= seqModulo || pkt.getAcknum() != -1) {
            System.out.println("Checksum failed, packet from A is corrupted!");
            corruptCount++;
            return;
        }

        System.out.println("Packet received at B with seq number " + pseq + ", payload: " + data);

        // Base case for window length of 1
        if (upperBound == expectSeq) {
            if (pseq == expectSeq) {
                expectSeq = (expectSeq + 1) % seqModulo;
                upperBound = (upperBound + 1) % seqModulo;
                toLayer5(pkt.getPayload());
                deliveryCount++;
                sendAckFromB(expectSeq);
                return;
            } else {
                sendAckFromB(expectSeq);
                return;
            }
        }

        if (pseq == expectSeq) {
            recvBuffer.put(expectSeq, pkt);
            while (recvBuffer.get(expectSeq) != null) {
                toLayer5(recvBuffer.get(expectSeq).getPayload());
                deliveryCount++;
                recvBuffer.remove(expectSeq);
                upperBound = (upperBound + 1) % seqModulo;
                expectSeq = (expectSeq + 1) % seqModulo;
            }
            sendAckFromB(expectSeq);
        } else {
            if (recvBuffer.containsKey(pseq)) {
                sendAckFromB(expectSeq);
                return;
            }

            if (upperBound < expectSeq) {
                if (pseq <= upperBound || pseq > expectSeq) {
                    recvBuffer.put(pseq, pkt);
                    sendAckFromB(expectSeq);
                } else {
                    sendAckFromB(expectSeq);
                }
            } else {
                if (pseq > expectSeq && pseq <= upperBound) {
                    recvBuffer.put(pseq, pkt);
                    sendAckFromB(expectSeq);
                } else {
                    sendAckFromB(expectSeq);
                }
            }
        }
    }

    // Initialization routine for B-side logic
    protected void bInit() {
        recvBuffer = new HashMap<>();
        expectSeq = 0;
        upperBound = (expectSeq + winSize - 1) % seqModulo;
    }

    // Final simulation summary
    protected void Simulation_done() {
        double totalRTT = 0;
        for (double t : rttSamples) totalRTT += t;

        double totalComm = 0;
        for (double t : commDurations) totalComm += t;

        System.out.println("\n\n===============STATISTICS=======================");
        System.out.println("Number of original packets transmitted by A:" + pktCount);
        System.out.println("Number of retransmissions by A:" + resendCount);
        System.out.println("Number of data packets delivered to layer 5 at B:" + deliveryCount);
        System.out.println("Number of ACK packets sent by B:" + ackCount);
        System.out.println("Number of corrupted packets:" + corruptCount);
        System.out.println("Ratio of lost packets:" + ((double) resendCount - corruptCount) / (pktCount + resendCount + ackCount));
        System.out.println("Ratio of corrupted packets:" + (double) corruptCount / (pktCount + ackCount));
        System.out.println("Average RTT:" + totalRTT / rttSamples.size());
        System.out.println("Average communication time:" + totalComm / commDurations.size());
        System.out.println("==================================================");
        System.out.println("\nEXTRA:");
    }
}
