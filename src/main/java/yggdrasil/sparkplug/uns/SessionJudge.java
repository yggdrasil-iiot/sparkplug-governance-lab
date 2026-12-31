package yggdrasil.sparkplug.uns;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Date;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import org.eclipse.tahu.message.model.Metric;
import org.eclipse.tahu.message.model.SparkplugBPayload;

/**
 * Tells of which session of an edge each message is: of one BEFORE the followed session, of THIS one, or of a NEXT one.
 * One record holds every live message and birth certificate that came, and each has the set of sessions it may be of. A
 * session leaves the set only when a rule excludes it: {@link #mayBe} for a message alone, {@link #fit} for two together.
 * What was not received, or is forgotten, excludes nothing. BEFORE and NEXT stand for any number of sessions.
 */
final class SessionJudge {

    private static final int RETAINED = -1;
    static final int BEFORE = 1, THIS = 2, NEXT = 4, ANY = 7;

    /** One message; its live copy and its certificate are one. */
    static final class Receipt {
        final String type, device;
        final Long seq;
        final Date sent;
        final int names;
        int connection;   // RETAINED: a certificate that the broker kept, of any time while the bridge was away
        int liveAt = -1, certifiedAt = -1;   // place in the order of arrival, on the live topic and on that of the certificates
        int may = ANY;
        int countedAt = -1;   // place among those applied since the seqs are counted; -1: not one of them
        boolean applied, taken, appliedBefore, ofLast;   // applied to the session followed now; to one before it; came before this session was followed: the clock of the one before may have been ahead; surely of the session followed last
        SparkplugBPayload payload;
        long cameAt;      // by the clock of the bridge
        boolean overtaken;   // one that was sent later came before it
        boolean perhaps;     // only a DBIRTH that also went on with the seqs of the session before tells so
        boolean astray;      // it is not the next one after what came before it: then messages do not come in order, or one was lost
        boolean outOfTurn;   // applied after one that came later on its topic
        boolean past;     // applied to the session before, and known to be of it
        boolean inLine;   // every live message since the NBIRTH came in the order of the seqs up to this one, none missing
        final List<SparkplugBPayload> copies = new ArrayList<>(2);   // the payload of each delivery: a value may be from any of them
        boolean foreign;  // found to be of another session than the followed one

        Receipt(String type, String device, SparkplugBPayload payload, int connection) {
            this.type = type;
            this.payload = payload;
            this.device = device;
            this.seq = payload.getSeq() == null ? null : payload.getSeq() & 0xFF;
            this.sent = payload.getTimestamp();
            this.connection = connection;
            this.names = names(payload);
            copies.add(payload);
        }

        private void again(SparkplugBPayload copy) {
            if (is(copy)) return;
            copies.add(copy);
            if (copies.size() > MAX_COPIES) copies.remove(0);
        }

        boolean is(SparkplugBPayload copy) {
            if (payload == copy) return true;   // its certificate may have come again so often that this one is forgotten
            for (SparkplugBPayload p : copies) if (p == copy) return true;
            return false;
        }

        boolean only(int session) { return may == session; }

        boolean birth() { return type.endsWith("BIRTH"); }

        private static int names(SparkplugBPayload p) {
            int h = 1;
            for (Metric m : p.getMetrics()) h = 31 * h + Objects.hash(m.getName(), m.getAlias(), m.getValue());
            return h;
        }

        @Override public String toString() { return (liveAt < 0 ? "c" : "") + type + device + ":" + seq + "@" + (sent == null ? "-" : sent.getTime()) + "=" + may; }
    }

    private final int stampMillis, window, most;
    private final long windowMillis;
    private final java.util.function.LongSupplier clock;
    private final List<Receipt> record = new ArrayList<>();
    private int arrivals, connection, followedAt, counted;
    private final java.util.Map<String, java.util.LinkedList<SparkplugBPayload>> birthOrder = new java.util.HashMap<>(), certificateOrder = new java.util.HashMap<>();   // by device: its last DBIRTHs, in the order of their topic; kept longer than the record
    private Date born;                 // stamp of the NBIRTH of THIS; null when it is not known
    private Date lastBorn;             // that of the session followed before
    private Date nextBorn;             // stamp of the first NBIRTH known of a NEXT one
    private int seqBefore = -2;        // the seq the session before would have gone on with; -1: not known, -2: there was none
    private boolean cutBefore;         // so many of it may have been missed that its seqs went round
    private java.util.Set<Integer> missedBefore = java.util.Set.of();
    private Receipt lastCounted, reached;   // the last one applied; that of the session before. The record may have forgotten them
    private Receipt death;             // the last NDEATH
    private Date lineSent;             // the latest stamp among those
    private long lastCame = -1;        // the seq of the last live message of this connection; -1: none yet
    private int inLine = -1;           // the last seq up to which that is so; -1: no more
    private boolean timeTells = true;  // false once the clock of the edge was set back

    SessionJudge(int stampMillis, int window, long windowMillis, int most, java.util.function.LongSupplier clock) {
        this.windowMillis = windowMillis;
        this.clock = clock;
        this.stampMillis = stampMillis;
        this.window = window;
        this.most = most;
    }

    /** Records a message, and what it tells about those that came before. */
    Receipt received(String type, String device, SparkplugBPayload payload, boolean certificate) {
        return received(type, device, payload, certificate, false);
    }

    Receipt received(String type, String device, SparkplugBPayload payload, boolean certificate, boolean retained) {
        Receipt r = null;
        Receipt fresh = new Receipt(type, device, payload, retained ? RETAINED : connection);
        if (fresh.birth()) for (Receipt o : record) if (sameBirth(o, fresh) && (certificate ? o.certifiedAt : o.liveAt) < 0) r = o;
        for (Receipt o : record) if ((certificate ? o.certifiedAt : o.liveAt) >= 0 && (certificate || o.connection == connection) && sameBirth(o, fresh)
                && !(!certificate && o.liveAt < followedAt && inLine >= 0 && fresh.seq != null && fresh.seq == ((inLine + 1) & 0xFF))) {   // delivered twice; not the next one of a session that began since
            if (!certificate) o.payload = payload;
            o.again(payload);
            return o;
        }
        if (r == null) {
            r = fresh;
            record.add(r);
        }
        r.again(payload);
        if (certificate) r.certifiedAt = arrivals++;
        else {
            r.liveAt = arrivals++;
            r.cameAt = clock.getAsLong();
            r.connection = connection;
            r.payload = payload;
            r.overtaken = overtaken(r);
            r.astray = astray(r);
            if (!"NBIRTH".equals(type)) {
                inLine = inLine >= 0 && r.seq != null && r.seq == ((inLine + 1) & 0xFF) ? (inLine + 1) & 0xFF : -1;
                if (inLine >= 0 && r.sent != null && lineSent != null && lineSent.getTime() - r.sent.getTime() > stampMillis) inLine = -1;   // sent before one that has a lower number: it is of another session
                if (inLine >= 0 && r.sent != null && (lineSent == null || r.sent.after(lineSent))) lineSent = r.sent;
                r.inLine = inLine >= 0;
            }
        }
        if ("NBIRTH".equals(type) && certificate && timeTells && born != null && r.sent != null && r.sent.after(born) && (nextBorn == null || r.sent.before(nextBorn))) {
            nextBorn = r.sent;
            all();
        } else judge(new ArrayDeque<>(List.of(r)));
        forget();
        return r;
    }

    /** The NBIRTH of the session that is followed from now on. What was known of the one before becomes the past. */
    void follow(Date nbirth, int seqBefore, boolean cutBefore, java.util.Set<Integer> missedBefore, boolean setBack) {
        boolean known = born != null && !setBack && timeTells;
        this.lastBorn = born;
        this.born = nbirth;
        this.followedAt = arrivals;
        this.inLine = 0;
        this.lineSent = nbirth;
        this.nextBorn = null;
        this.seqBefore = seqBefore;
        this.cutBefore = cutBefore;
        this.missedBefore = missedBefore;
        this.timeTells = nbirth != null && !setBack;
        this.reached = lastCounted;
        this.lastCounted = null;
        for (var births : List.of(birthOrder, certificateOrder)) births.values().removeIf(all -> all.stream().noneMatch(b -> known && !b.getTimestamp().before(lastBorn) || record.stream().anyMatch(r -> sameStamp(r.payload, b))));   // of sessions long ago
        for (Receipt r : record) {
            r.appliedBefore = true;
            r.ofLast = known && (r.applied || r.may == THIS);
            r.taken |= r.applied;
            r.applied = false;
            r.countedAt = -1;
            r.foreign = false;
            // One that was of a next session may be of this one, or of one after it; one that may have been of the last one now may be of before.
            r.may = !known ? ANY : ((r.may & (BEFORE | THIS)) != 0 ? BEFORE : 0) | ((r.may & NEXT) != 0 ? ANY : 0);
            if ("NBIRTH".equals(r.type) && nbirth != null && nbirth.before(r.sent == null ? nbirth : r.sent) && r.certifiedAt >= 0 && r.liveAt < 0 && (nextBorn == null || r.sent.before(nextBorn))) nextBorn = r.sent;
        }
        all();
    }

    /** An NDEATH came: it is not judged. That of an earlier session says nothing about the order: the broker sends it when it finds the connection dead, which may be long after the next NBIRTH. */
    void died(SparkplugBPayload payload) {
        death = new Receipt("NDEATH", "", payload, connection);
        death.liveAt = arrivals++;
    }

    /** The connection was lost: what came before it says nothing about the order of what comes now. */
    void disconnected() {
        connection++;
        lastCame = -1;
    }

    /** The clock of the edge was set back: stamps tell nothing any more. */
    void clockSetBack() {
        timeTells = false;
        nextBorn = null;
        for (Receipt r : record) r.may = ANY;
        all();
    }

    /** Its turn came, but it could not be read: values of its device that were sent before it are not current. */
    void unread(SparkplugBPayload payload) {
        Receipt r = of(payload);
        if (r != null) r.applied = false;
    }

    /** It was applied to the session that is followed, in its turn and with nothing against it. */
    void applied(SparkplugBPayload payload) {
        Receipt r = of(payload);
        if (r == null) return;
        r.applied = true;
        r.countedAt = counted++;
        r.outOfTurn = r.liveAt >= 0 && record.stream().anyMatch(o -> o.countedAt >= 0 && o.applied && o != r && o.liveAt > r.liveAt && o.connection == r.connection && o.type.equals(r.type) && o.device.equals(r.device)
                && o.sent != null && r.sent != null && (r.birth() ? !o.sent.before(r.sent) : o.sent.after(r.sent)));   // a topic keeps its order: the two are not of one session
        if (r.seq != null && r.sent != null && !"NBIRTH".equals(r.type)) lastCounted = r;
    }

    Receipt of(SparkplugBPayload payload) {
        for (int i = record.size() - 1; i >= 0; i--) if (record.get(i).is(payload)) return record.get(i);
        return null;
    }

    /** A copy with some of its metrics is the same message. */
    void copied(SparkplugBPayload payload, SparkplugBPayload copy) {
        Receipt r = of(payload);
        if (r != null) r.again(copy);
    }

    /** Whether it can be of the followed session; one that is forgotten can. */
    boolean mayBeThis(SparkplugBPayload payload) {
        Receipt r = of(payload);
        return r == null || (r.may & THIS) != 0;
    }

    /**
     * The payload of the live DBIRTH that surely names this DATA: the last one of its device before it in the followed session,
     * when every message between the two came, so that no other one can have been lost. Null when that is not known.
     */
    SparkplugBPayload namedBy(String device, SparkplugBPayload data) {
        Receipt d = of(data);
        if (d == null || d.seq == null || d.sent == null) return null;
        for (int back = 1; back < 128; back++) {
            long seq = (d.seq - back) & 0xFF;
            Receipt at = null, birth = null;
            boolean several = false;
            for (Receipt r : record) {
                if (r.seq == null || r.seq != seq || r.liveAt < 0 || r.connection != d.connection || (r.may & THIS) == 0 || r.sent == null || Math.abs(d.sent.getTime() - r.sent.getTime()) > ROUND_MILLIS) continue;
                if ((r.may & BEFORE) == 0 && (at == null || r.applied || !at.applied)) {
                    several = at != null && at.applied == r.applied;
                    at = r;
                }
                if ("DBIRTH".equals(r.type) && r.device.equals(device)) {
                    if (birth != null) return null;   // which of the two it is, is not known
                    birth = r;
                }
            }
            if (several || at != null && birth != null && at != birth) return null;
            if (birth != null && (birth.may & BEFORE) != 0) return null;   // it may be of the session before
            if (birth != null) return birth.sent.getTime() - d.sent.getTime() > stampMillis ? null : birth.payload;
            if (at == null || at.device.equals(device) && "DDEATH".equals(at.type)) return null;
        }
        return null;
    }

    /**
     * The payload of the last live DBIRTH of the device, when it came after the applied one and was sent before this DATA: a topic
     * keeps its order, so the names of the applied one are surely old, whatever its seq. Null when the applied one stands. Also when none is applied (null): then the last one gives them.
     */
    SparkplugBPayload lastBornFor(String device, SparkplugBPayload data, SparkplugBPayload applied) {
        Receipt d = of(data), a = of(applied), last = null;
        if (d == null || d.sent == null || born == null || !timeTells || applied != null && (a == null || a.liveAt < 0 || a.connection != d.connection)) return null;   // that one is known from its certificate, or forgotten
        for (Receipt r : record) {
            if (r.liveAt < 0 || r.liveAt > d.liveAt || r.connection != d.connection || !r.device.equals(device) || !r.type.startsWith("D") || r.type.endsWith("DATA")) continue;
            if (last == null || r.liveAt > last.liveAt && ("DBIRTH".equals(r.type) || r.sent != null && last.sent != null && !r.sent.before(last.sent))) last = r;
        }
        if (last == null || last == a || !"DBIRTH".equals(last.type) || last.sent == null || last.sent.before(born) || d.sent.getTime() - last.sent.getTime() <= stampMillis) return null;
        for (Receipt r : record) if ("DBIRTH".equals(r.type) && r.device.equals(device) && r.liveAt > d.liveAt && r.connection == d.connection && r.sent != null
                && !r.sent.before(last.sent) && d.sent.getTime() - r.sent.getTime() > stampMillis) return null;   // one after it on their topic was sent before this DATA as well, and came later
        if (a != null) return last.liveAt < a.liveAt || last.names == a.names ? null : last.payload;
        for (Receipt r : record) if (r.liveAt < 0 && "DBIRTH".equals(r.type) && r.device.equals(device) && r.sent != null
                && (r.sent.after(last.sent) || last.certifiedAt >= 0 && r.certifiedAt > last.certifiedAt)) return null;   // a later one is still under way: its certificate came first
        if (last.seq == null || d.seq == null) return null;
        for (int q = (int) ((last.seq + 1) & 0xFF); q != d.seq; q = (q + 1) & 0xFF) {   // what is missing between them may be another DBIRTH
            boolean came = false;
            for (Receipt r : record) came |= r.seq != null && r.seq == q && r.liveAt >= 0 && r.connection == d.connection && r.sent != null && !r.sent.before(last.sent) && !r.sent.after(d.sent);
            if (!came) return null;
        }
        return last.payload;
    }

    /** The same for a device whose names are not known: only when every other DBIRTH that was under way with the last one has come before this DATA. */
    SparkplugBPayload longBornFor(String device, SparkplugBPayload data) {
        SparkplugBPayload last = lastBornFor(device, data, null);
        return last == null || of(data).cameAt - of(last).cameAt < windowMillis ? null : last;
    }

    private static final long NEAR = 100;
    private static final long ROUND_MILLIS = 60_000;

    /**
     * Whether a DATA was sent before this DBIRTH: it has the names of another one. They have two topics, so it may have come after
     * it, though not by more than messages may be late: with a stamp that is earlier than that, the clock was set back in between.
     */
    boolean before(SparkplugBPayload data, SparkplugBPayload birth) {
        Receipt d = of(data), b = of(birth);
        return d != null && b != null && timeTells && d.connection == b.connection && b.liveAt >= 0 && d.sent != null && b.sent != null
                && b.sent.getTime() - d.sent.getTime() > stampMillis && (b.liveAt > d.liveAt || b.sent.getTime() - d.sent.getTime() <= windowMillis);
    }

    boolean cameAfter(SparkplugBPayload data, SparkplugBPayload birth) {
        return of(data).liveAt > of(birth).liveAt;
    }

    /** Whether the session before may have sent it: stamped together with the NBIRTH, with a seq that session was near. */
    private boolean nearBefore(Receipt r) {
        return born != null && r.sent != null && r.seq != null && Math.abs(r.sent.getTime() - born.getTime()) <= stampMillis && seqBefore >= 0 && !cutBefore
                && (((r.seq - seqBefore) & 0xFF) <= window || missedBefore.contains(r.seq.intValue()));
    }

    /** Whether nothing on its topic says that it is not of the session before: neither its set, nor what came there before it. */
    private boolean openBefore(Receipt r) {
        if ((r.may & BEFORE) == 0) return false;
        if (r.liveAt < 0) return true;
        Receipt last = null;
        for (Receipt o : record) {   // in the order of arrival
            if (o.taken || o.liveAt < 0 || o.liveAt > r.liveAt || o.connection != r.connection || !o.type.equals(r.type) || !o.device.equals(r.device)
                    || o.seq == null || o.sent == null || o.sent.before(born)) continue;
            if (last != null && ((last.seq - o.seq) & 0xFF) < 128) return false;
            if (o != r && !nearBefore(o)) return false;
            last = o;
        }
        return true;
    }

    /** It may be of this session or of the one before, and most likely is of that: one with a seq before it here was sent later. */
    boolean ratherBefore(SparkplugBPayload payload) {
        Receipt r = of(payload);
        if (r == null || !nearBefore(r) || !r.sent.before(born) && !openBefore(r)) return false;
        for (Receipt o : record) {
            if (o != r && !o.taken && o.liveAt >= 0 && (o.may & THIS) != 0 && o.seq != null && o.sent != null && r.sent.before(o.sent) && o.seq < r.seq
                    && !o.sent.before(born) && o.sent.getTime() - r.sent.getTime() >= r.sent.getTime() - born.getTime()   // the smaller disorder of stamps is the likelier
                    && !(nearBefore(o) && openBefore(o))) return true;
        }
        return false;
    }

    /** Whether it has no place in this session: a different message had its seq, or what was applied around it was sent at another time. */
    boolean misfits(SparkplugBPayload payload) {
        Receipt r = of(payload);
        if (r == null || r.seq == null || r.sent == null || born == null) return false;
        for (Receipt o : record) {
            if (o == r || !o.applied || o.seq == null || o.sent == null || o.sent.before(born) || maybeBefore(o) && !"NBIRTH".equals(o.type)) continue;   // one that is not surely of this session says nothing
            long later = o.sent.getTime() - r.sent.getTime();
            if (o.seq.equals(r.seq) || (((r.seq - o.seq) & 0xFF) < 128 ? later > stampMillis : later < -stampMillis)) return true;
        }
        return false;
    }

    /** Whether it is of the next session: another message had its seq here, and it was sent after all that were applied. */
    boolean startsNext(SparkplugBPayload payload, boolean anotherWaits) {
        Receipt r = of(payload);
        if (r == null || r.seq == null || r.sent == null || nearBefore(r) && !r.sent.before(born)) return false;
        boolean another = anotherWaits;
        for (Receipt o : record) {
            if (o == r || o.countedAt < 0 || o.countedAt < counted - window || o.seq == null) continue;   // only the last ones: the seqs go round
            if (o.sent == null || !o.sent.before(r.sent)) return false;
            another |= o.seq.equals(r.seq);
        }
        return another;
    }

    /** Whether the session before may have sent it as well. */
    boolean maybeBefore(SparkplugBPayload payload) {
        Receipt r = of(payload);
        return r != null && maybeBefore(r);
    }

    /** Stamped after the NBIRTH it is of a session since; with no session before it can only be of this one. */
    private boolean maybeBefore(Receipt r) {
        if (born == null || !timeTells || r.sent == null || seqBefore == -2 || r.sent.after(born) || (r.may & BEFORE) == 0) return false;
        for (Receipt o : record) {   // a topic keeps its order
            if (o != r && o.countedAt >= 0 && o.liveAt >= 0 && o.liveAt < r.liveAt && o.connection == r.connection && o.type.equals(r.type) && o.device.equals(r.device) && o.sent != null && o.sent.after(born)) return false;
        }
        return true;
    }

    /**
     * What keeps a value of this message from being known as the current one: the message itself, when another session may
     * have sent it, and those of its device that were sent later and are not applied. Empty when nothing does.
     */
    List<Receipt> against(SparkplugBPayload value, java.util.function.Predicate<Receipt> waits) {
        Receipt v = of(value);
        if (v == null) return List.of();   // forgotten: the session went on for long after it
        List<Receipt> out = new ArrayList<>();
        if (!sure(v)) out.add(v);
        for (Receipt x : record) if (x != v && replaces(x, v) && !waits.test(x)) out.add(x);
        return out;
    }

    /** Whether every message here is applied and surely of this session, or surely not of it: then none is against a value of this session. */
    boolean nothingDoubtful() {
        for (Receipt r : record) {
            if ("DBIRTH".equals(r.type) && r.may == NEXT && r.liveAt >= 0 && !r.applied) return false;   // it may have the stamp of one that is applied
            if ("NBIRTH".equals(r.type) || (r.may & THIS) == 0) continue;
            if (r.countedAt >= 0 && r.applied ? r.outOfTurn || maybeBefore(r) : !r.applied && (r.liveAt >= 0 || r.taken)) return false;
        }
        return true;
    }

    /** Whether this one, which was against a value, still is. */
    boolean stillAgainst(Receipt x, SparkplugBPayload value) {
        Receipt v = of(value);
        return x.is(value) ? !sure(x) : v == null || replaces(x, v);
    }

    /**
     * Whether no other session can have sent it. One that the session before may have sent as well is of this one when this
     * one surely went on after it and no other message with its seq came in the time that messages may be late.
     */
    private boolean sure(Receipt r) {
        if (born == null || !timeTells || r.sent == null || "NBIRTH".equals(r.type)) return true;
        if (r.outOfTurn) return false;
        if (!maybeBefore(r)) return true;
        if (r.countedAt < 0 || clock.getAsLong() - r.cameAt < windowMillis) return false;
        boolean wentOn = r.inLine && inTurn() && clock.getAsLong() - r.cameAt >= 2 * windowMillis;   // else the one of this session with its seq would have come
        for (Receipt o : record) {
            if (o == r || o.liveAt < 0 || wentOn && o.liveAt < r.liveAt) continue;   // what came before it in order is no rival
            if (r.seq != null && r.seq.equals(o.seq) && (o.may & THIS) != 0 && !(o.applied && r.applied)) return false;   // both applied: the seqs went round
            wentOn |= o.countedAt > r.countedAt && !maybeBefore(o);
        }
        return wentOn;
    }

    /** Whether every message since the NBIRTH came as it was sent, up to this one: it is applied at once, though it may be in doubt for a while. */
    boolean inOrder(SparkplugBPayload payload) {
        Receipt r = of(payload);
        return r != null && r.inLine && inOrder();
    }

    /** Whether no message in the record came after one that was sent later. */
    private boolean inOrder() {
        for (Receipt r : record) if (r.overtaken && r.connection == connection) return false;
        return true;
    }

    /** The same, but where the session before may have sent all that came before the NBIRTH, it did. */
    boolean inTurn() {
        for (Receipt r : record) if (r.astray || r.overtaken && !r.perhaps && r.connection == connection) return false;   // a number left out tells it of the connection before as well
        return true;
    }

    boolean cameLive(SparkplugBPayload payload) {
        Receipt r = of(payload);
        return r != null && r.liveAt >= 0 && r.connection == connection;
    }

    /** Whether live messages came before this live NBIRTH, all in order and none sent after it: they are of the session that it ends. */
    boolean endsWith(SparkplugBPayload nbirth) {
        Receipt n = of(nbirth);
        if (n == null || n.sent == null || !timeTells || !inTurn()) return false;
        boolean any = false;
        for (Receipt r : record) if (r != n && r.liveAt >= 0 && r.liveAt < n.liveAt && r.connection == n.connection && r.seq != null) {
            if (r.sent == null || r.sent.after(n.sent)) return false;   // that one overtook it
            any = true;
        }
        return any;
    }

    /**
     * Whether it does not go on from the live message before it. The stamps need not tell that: messages of one millisecond
     * may come in another order. A certificate that comes before a live message tells nothing: brokers send it first.
     */
    private boolean astray(Receipt r) {
        if (r.seq != null) {
            boolean next = lastCame < 0 || "NBIRTH".equals(r.type) || r.seq == ((lastCame + 1) & 0xFF);
            if (!next) for (Receipt o : record) if (o != r && o.liveAt >= 0 && o.connection == r.connection && o.type.equals(r.type) && o.device.equals(r.device) && o.names == r.names && sameStamp(o.payload, r.payload)) return false;   // delivered twice
            lastCame = r.seq;
            if (!next) return true;
        }
        return false;
    }

    /** Whether the certificate of the first one came after that of the other one: then it was born after it. */
    private static boolean certifiedAfter(Receipt o, Receipt r) {
        return r.certifiedAt >= 0 && o.certifiedAt > r.certifiedAt;
    }

    /** Whether one that was sent later came before it: then the topics do not come in order. */
    private boolean overtaken(Receipt r) {
        if (r.sent == null) return false;
        if ("NBIRTH".equals(r.type) && death != null && death.connection == r.connection && death.sent != null && death.sent.after(r.sent)
                && java.util.Objects.equals(JsonBridgeCore.bdSeq(death.payload), JsonBridgeCore.bdSeq(r.payload))) return true;   // the end of the session came before its NBIRTH
        for (Receipt o : record) {
            if (o == r || o.liveAt < 0 || o.sent == null || o.connection != r.connection) continue;
            if (o.sent.getTime() - r.sent.getTime() > stampMillis) { r.perhaps = false; return true; }
            if ("NBIRTH".equals(r.type) && "DBIRTH".equals(o.type) && !o.sent.before(r.sent)) {
                if (o.sent.after(r.sent) || certifiedAfter(o, r)) { r.perhaps = false; return true; }   // the stamps of two sessions do not go back
                r.perhaps = true;
            }
        }
        return r.perhaps;
    }

    /** Whether it has no place in this session together with its NBIRTH and what was applied. */
    private boolean foreign(Receipt x) {
        if (misfits(x.payload)) return true;
        int last = 0, came = -1;
        for (Receipt o : record) if (o.countedAt > came && o.seq != null) { came = o.countedAt; last = o.seq.intValue(); }
        if (nearBefore(x) && ((x.seq - last) & 0xFF) > window) return true;   // so many would be missing between, and the session before had this one to come
        for (Receipt o : record) if (o != x && (o.countedAt >= 0 && !(maybeBefore(o) && !maybeBefore(x)) || "NBIRTH".equals(o.type) && o.sent != null && o.sent.equals(born)) && !fit(x, THIS, o, THIS)) return true;
        return false;
    }

    /** Whether a message of this session that would have been sent before x did not come. */
    private boolean missedBefore(Receipt x) {
        if (inLine < 0 || x.seq == null) return false;
        for (int q = (inLine + 1) & 0xFF; q != x.seq; q = (q + 1) & 0xFF) {
            boolean came = false;
            for (Receipt o : record) came |= o.liveAt >= 0 && o.seq != null && o.seq == q && o.sent != null && !o.sent.before(born);
            if (!came) return true;
        }
        return false;
    }

    /** Whether x is not applied, was sent after v by its device, and had its time to be applied. */
    private boolean replaces(Receipt x, Receipt v) {
        if (timeTells && !x.applied && x.birth() && x.type.equals(v.type) && x.device.equals(v.device) && x.liveAt > v.liveAt && v.liveAt >= 0 && x.connection == v.connection
                && x.names != v.names && sameStamp(x.payload, v.payload)) return true;   // of another session with the same stamp, after it on their topic
        if (!timeTells || x.applied || born != null && x.sent != null && x.sent.before(born) || x.liveAt < 0 || !x.device.equals(v.device) || x.sent == null || v.sent == null
                || (x.may & THIS) == 0 || clock.getAsLong() - x.cameAt < windowMillis) return false;   // of a next session: its NBIRTH would have come
        if (x.liveAt < v.liveAt && (v.inLine || "NBIRTH".equals(v.type)) && x.connection == v.connection && inTurn()) return false;   // it came before the NBIRTH, and all came in order: it is of the session before
        x.past |= x.taken && missedBefore(x);   // of this session, those would have come by now
        x.foreign = x.past || foreign(x);
        if (x.foreign) return false;
        long later = x.sent.getTime() - v.sent.getTime();
        if (Math.abs(later) > stampMillis || x.seq == null || v.seq == null) return later > 0;
        int ahead = (int) ((x.seq - v.seq) & 0xFF);
        return ahead > 0 && ahead < 128;
    }

    /** Whether another message with its seq is here that was sent since the NBIRTH, and not surely after it: then this one may be of the next session. */
    boolean laterOfTwo(SparkplugBPayload payload) {
        Receipt r = of(payload);
        if (r == null || r.seq == null || r.sent == null || born == null || !timeTells) return false;
        for (Receipt o : record) {
            if (o != r && o.liveAt >= 0 && o.connection == r.connection && !o.applied && !o.taken && (o.may & THIS) != 0 && r.seq.equals(o.seq)
                    && o.sent != null && !(o.sent.equals(r.sent) && o.type.equals(r.type) && o.device.equals(r.device))   // sent again
                    && !o.sent.before(born) && !nearBefore(o) && r.sent.getTime() - o.sent.getTime() >= -stampMillis) return true;
        }
        return false;
    }

    /** What was applied is not taken for this session any more, or its seqs start again. */
    void appliedNothing() {
        for (Receipt r : record) r.countedAt = -1;
    }

    /** Stamped together with the NBIRTH, with a seq the session before was near, and nothing on its topic excludes that one: it is as likely the last one of that. */
    boolean eitherBefore(SparkplugBPayload payload) {
        Receipt r = of(payload);
        return r != null && nearBefore(r) && !r.sent.before(born) && openBefore(r);
    }

    /** Stamped in the millisecond of the NBIRTH, with a seq that the session before was about to send; when that is not known, with one of the first. */
    boolean withTheNbirth(SparkplugBPayload payload) {
        Receipt r = of(payload);
        return r != null && born != null && r.seq != null && born.equals(r.sent) && seqBefore != -2 && ((r.seq - seqBefore) & 0xFF) <= window;
    }

    /** Of two births of one device that were stamped together: whether the first one came later on their topic. Null when that is not known. */
    Boolean bornLater(SparkplugBPayload p, SparkplugBPayload other) {
        if (sameStamp(p, other)) {   // of two sessions, when they do not declare the same
            Receipt a = of(p), b = of(other);
            if (a == null || b == null || a == b || a.names == b.names || a.connection != b.connection) return null;
            return a.liveAt >= 0 && b.liveAt >= 0 ? (Boolean) (a.liveAt > b.liveAt) : a.certifiedAt >= 0 && b.certifiedAt >= 0 ? (Boolean) (a.certifiedAt > b.certifiedAt) : null;
        }
        if (p.getTimestamp() == null || other.getTimestamp() == null || p.getSeq() == null || other.getSeq() == null
                || Math.abs(p.getTimestamp().getTime() - other.getTimestamp().getTime()) > stampMillis) return null;
        for (var births : List.of(birthOrder, certificateOrder)) for (var all : births.values()) {
            int at = -1, before = -1;
            for (int i = 0; i < all.size(); i++) {
                if (sameStamp(all.get(i), p)) at = i;
                if (sameStamp(all.get(i), other)) before = i;
            }
            if (at >= 0 && before >= 0) return at > before;
        }
        return null;
    }

    /** Whether a DBIRTH of the session that began then came for this device, and no DDEATH that is known followed it. */
    boolean bornSince(String device, SparkplugBPayload death, Date nbirth) {
        for (var births : List.of(birthOrder, certificateOrder)) {
            SparkplugBPayload birth = births.containsKey(device) ? births.get(device).peekLast() : null;
            if (birth != null && birth.getTimestamp() != null && !JsonBridgeCore.sentBefore(birth, nbirth)
                    && (death == null || sameStamp(death, birth) || JsonBridgeCore.after(birth, death))) return true;
        }
        return false;
    }

    /** Keeps the order the births of a device came in on one topic; false when it came before. */
    boolean born(boolean certificate, String device, SparkplugBPayload birth) {
        if (birth.getTimestamp() == null || birth.getSeq() == null) return true;
        java.util.LinkedList<SparkplugBPayload> all = (certificate ? certificateOrder : birthOrder).computeIfAbsent(device, k -> new java.util.LinkedList<>());
        if (all.stream().anyMatch(b -> sameStamp(b, birth))) return false;
        all.add(new SparkplugBPayload(birth.getTimestamp(), List.of(), birth.getSeq(), null, null));
        if (all.size() > MAX_BORN) all.removeFirst();
        return true;
    }

    private static boolean sameStamp(SparkplugBPayload a, SparkplugBPayload b) {
        return a != null && b != null && Objects.equals(a.getSeq(), b.getSeq()) && a.getTimestamp() != null && a.getTimestamp().equals(b.getTimestamp());
    }

    List<Receipt> record() { return record; }

    private void all() { judge(new ArrayDeque<>(record)); }

    /** Takes from the sets what does not fit, until nothing changes any more. */
    private void judge(Deque<Receipt> changed) {
        for (Receipt r : List.copyOf(changed)) {
            r.may &= mayBe(r);
            if (r.may == 0) { contradiction(); return; }
        }
        while (!changed.isEmpty()) {
            Receipt x = changed.poll();
            for (Receipt y : record) {
                if (y == x) continue;
                if (narrow(x, y) && !changed.contains(x)) changed.add(x);
                if (narrow(y, x) && !changed.contains(y)) changed.add(y);
                if (x.may == 0 || y.may == 0) { contradiction(); return; }
            }
        }
    }

    /** Nothing fits: a stamp or a seq does not mean what the rules take it for. Then nothing is known. */
    private void contradiction() {
        contradictions++;
        timeTells = false;
        for (Receipt r : record) r.may = ANY;
    }
    int contradictions;

    private boolean narrow(Receipt r, Receipt by) {
        int may = 0;
        for (int a = BEFORE; a <= NEXT; a <<= 1) if ((r.may & a) != 0) {
            for (int b = BEFORE; b <= NEXT; b <<= 1) if ((by.may & b) != 0 && fit(r, a, by, b)) { may |= a; break; }
        }
        boolean less = may != r.may;
        r.may = may;
        return less;
    }

    /**
     * Whether the message that seqBefore was counted from was stamped in the time of the session before. When that session was
     * short, it may have been of the one before it, or of this one: then seqBefore does not tell what that session sent.
     */
    private boolean lastReached() {
        if (lastBorn == null || reached == null) return true;
        return ((reached.seq + 1) & 0xFF) == seqBefore && !reached.sent.before(lastBorn) && !reached.sent.after(born);
    }

    /** The sessions a message alone may be of: by its stamp, and by the seqs the session before still had to send. */
    private int mayBe(Receipt r) {
        if (born == null || !timeTells || r.sent == null) return ANY;
        long after = r.sent.getTime() - born.getTime();
        int may = ANY;
        if ("NBIRTH".equals(r.type)) return after == 0 ? ANY : after < 0 ? BEFORE : NEXT;
        if (after < -stampMillis) return BEFORE;
        if (after < 0) may &= ~NEXT;
        if (after > stampMillis) may &= r.appliedBefore ? ANY : ~BEFORE;
        else if (r.seq != null && seqBefore >= 0 && !cutBefore && lastReached() && ((r.seq - seqBefore) & 0xFF) > window && !missedBefore.contains(r.seq.intValue()) && r.liveAt >= 0 && !r.taken && !beforeLast(r) && !passedOver(r) && !followsBefore(r)) may &= ~BEFORE;
        if ((may & BEFORE) != 0 && after >= 0 && r.liveAt >= 0 && !r.taken && r.seq != null) for (Receipt o : record) {
            if (o != r && r.seq.equals(o.seq) && o.sent != null && (o.ofLast || lastBorn != null && o.sent.after(lastBorn)) && o.sent.getTime() < born.getTime() - stampMillis && r.sent.getTime() - o.sent.getTime() < 200 && !bornBetween(o, r)) may &= ~BEFORE;
        }
        if (nextBorn != null) {
            long next = r.sent.getTime() - nextBorn.getTime();
            if (next > stampMillis) may &= ~THIS;
        }
        return may;
    }

    /** Whether a session is known to have begun between the two: then both may be of sessions before, though they have one seq. */
    private boolean bornBetween(Receipt o, Receipt r) {
        for (Receipt b : record) if ("NBIRTH".equals(b.type) && b.sent != null && b.sent.after(o.sent) && !b.sent.after(r.sent) && b.sent.before(born)) return true;
        return false;
    }

    /** Whether the session before may have sent it before the last ones that were applied: it came then, and no other one with its seq was applied. */
    private boolean passedOver(Receipt r) {
        if (((seqBefore - r.seq) & 0xFF) > window) return false;
        for (Receipt o : record) if (o != r && o.taken && r.seq.equals(o.seq) && o.sent != null && !o.sent.after(born) && (o.sent.before(born) || !r.sent.before(born)) && (lastBorn == null || !o.sent.before(lastBorn)) && Math.abs(o.sent.getTime() - r.sent.getTime()) <= ROUND_MILLIS) return false;
        return true;
    }

    /** Whether the session before got further than what was applied of it: messages of it with seqs shortly before this one came. */
    private boolean followsBefore(Receipt r) {
        for (Receipt o : record) {
            if (o == r || o.taken || o.liveAt < 0 || o.seq == null || o.sent == null || lastBorn != null && !o.sent.after(lastBorn) || born.getTime() - o.sent.getTime() <= stampMillis) continue;
            int ahead = (int) ((r.seq - o.seq) & 0xFF);
            if (ahead > 0 && ahead <= window) return true;
        }
        return false;
    }

    /**
     * Whether this one, surely of the followed session, has the seq of one that was applied and may be of the session before:
     * then that one was, and so were those after it. Not when one of them gave names.
     */
    boolean displaces(SparkplugBPayload payload) {
        Receipt r = of(payload), taken = null;
        if (r == null || r.seq == null || r.sent == null || !timeTells || born == null || !r.sent.after(born) || (r.may & THIS) == 0) return false;
        for (Receipt o : record) if (o != r && o.countedAt >= 0 && r.seq.equals(o.seq) && maybeBefore(o)) taken = o;
        if (taken == null) return false;
        for (Receipt o : record) if (o.countedAt >= taken.countedAt && o.birth()) return false;
        int from = taken.countedAt;
        for (Receipt o : record) if (o.countedAt >= from) {
            o.countedAt = -1;
            o.applied = false;
            o.may = BEFORE;
        }
        return true;
    }

    /** The applied message that has the seq of this one and may be of the session before, when this one surely is not: it was sent after the NBIRTH, or came after that one on its topic. Null when there is none. */
    Receipt rival(SparkplugBPayload payload) {
        Receipt r = of(payload);
        if (r == null || r.applied || r.seq == null || r.sent == null || !timeTells || born == null || r.sent.before(born) || (r.may & THIS) == 0) return null;
        for (Receipt o : record) if (o != r && o.applied && o.countedAt >= 0 && r.seq.equals(o.seq) && maybeBefore(o)
                && (r.sent.after(born) || o.type.equals(r.type) && o.device.equals(r.device) && o.connection == r.connection && o.liveAt >= 0 && o.liveAt < r.liveAt)) return o;
        return null;
    }

    /** The first one was applied, but is of the session before; the other one is of this session. */
    void replaced(Receipt r, SparkplugBPayload by) {
        r.countedAt = -1;
        r.applied = false;
        r.may = BEFORE;
        of(by).may = THIS;
    }

    /** The live DBIRTH of the device that came after this one on their topic, may be of the followed session and is not applied. Null when there is none. */
    Receipt bornInstead(Receipt birth) {
        Receipt last = null;
        for (Receipt o : record) if (o != birth && "DBIRTH".equals(o.type) && o.device.equals(birth.device) && o.connection == birth.connection && o.liveAt > birth.liveAt && !o.applied && (o.may & THIS) != 0) last = o;
        return last;
    }

    /** Whether it may be of a session before the last one, of which no seq is known: not stamped after the NBIRTH of the last one. */
    private boolean beforeLast(Receipt r) {
        return lastBorn != null && !r.sent.after(lastBorn);
    }

    /** Whether one message can be of session a while the other one is of session b. */
    private boolean fit(Receipt x, int a, Receipt y, int b) {
        if (x.connection == y.connection && x.type.equals(y.type) && x.device.equals(y.device)) {   // one topic keeps its order
            if (x.liveAt >= 0 && y.liveAt >= 0 && !inOrder(x, a, y, b, x.liveAt < y.liveAt)) return false;
            if (x.certifiedAt >= 0 && y.certifiedAt >= 0 && !inOrder(x, a, y, b, x.certifiedAt < y.certifiedAt)) return false;
        }
        if (!timeTells || x.sent == null || y.sent == null) return true;
        if (born != null && x.seq != null && x.seq.equals(y.seq) && x.connection == y.connection) {   // of two with one seq the one stamped before the NBIRTH is not of this session
            if (a == THIS && x.sent.before(born) && !y.sent.before(born) && y.sent.getTime() - born.getTime() <= NEAR) return false;
            if (b == THIS && y.sent.before(born) && !x.sent.before(born) && x.sent.getTime() - born.getTime() <= NEAR) return false;
        }
        long later = x.sent.getTime() - y.sent.getTime();
        if (a < b && later > stampMillis && !(a == BEFORE && x.appliedBefore) || a > b && later < -stampMillis && !(b == BEFORE && y.appliedBefore)) return false;   // sessions follow each other
        if (a != THIS || b != THIS || x.seq == null || y.seq == null || x.connection != y.connection || x.liveAt < 0 || y.liveAt < 0) return true;
        return later > stampMillis ? canFollow(x, y, later) : later < -stampMillis ? canFollow(y, x, -later) : !x.seq.equals(y.seq);
    }

    /** The first of two on one topic is not of a later session, and in this one not of a later seq. */
    private boolean inOrder(Receipt x, int a, Receipt y, int b, boolean first) {
        if (first ? a > b : a < b) return false;
        if (timeTells && x.sent != null && y.sent != null && (first ? y.sent.before(x.sent) : x.sent.before(y.sent))) return true;   // its time says as well that it is late
        if (a != THIS || b != THIS || x.seq == null || y.seq == null || !timeTells || x.sent == null || y.sent == null) return true;
        return first ? canFollow(y, x, y.sent.getTime() - x.sent.getTime()) : canFollow(x, y, x.sent.getTime() - y.sent.getTime());
    }

    /**
     * Whether x can have been sent after y in one session, stamped so many ms later. A seq that is behind can, when it
     * went round between them; it cannot have when that takes more messages than ms, and only few came between them.
     */
    private boolean canFollow(Receipt x, Receipt y, long later) {
        int ahead = (int) ((x.seq - y.seq) & 0xFF);
        if (ahead == 0) ahead = 256;
        if (256 - ahead >= BEHIND || x.connection != y.connection) return true;
        return ahead <= later + 2 * stampMillis || SPARSE * Math.abs(place(x) - place(y)) >= ahead;
    }
    private static final int MAX_BORN = 4, MAX_COPIES = 8;
    static final int BEHIND = 64, SPARSE = 8;

    private static int place(Receipt r) { return r.liveAt >= 0 ? r.liveAt : r.certifiedAt; }

    private static boolean sameBirth(Receipt a, Receipt b) {
        return a.type.equals(b.type) && a.device.equals(b.device) && Objects.equals(a.seq, b.seq) && a.sent != null && a.sent.equals(b.sent) && a.names == b.names;
    }

    /** Keeps the last ones that came. */
    private void forget() {
        while (record.size() > most) record.remove(record.stream().min(java.util.Comparator.comparingInt(r -> Math.max(r.liveAt, r.certifiedAt))).get());
    }
}
