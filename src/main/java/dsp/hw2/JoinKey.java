package dsp.hw2;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Partitioner;

//Job 3: join the trigram counts with the statistics and calculate each probability.
/*It reads two outputs:
            - From Job 1: each trigram with its counts (c0, c1).
        - From Job 2: the four statistics for each count bucket. */
///////will be changed later-------------------------------
public class JoinKey implements WritableComparable<JoinKey> {

    public static final byte STATS = 0;
    public static final byte TRIGRAM = 1;

    //r: the count bucket they’re grouped under.
    //type: STATS or TRIGRAM. STATS has the lower value so it sorts first.
    private long r;
    private byte type;

    public JoinKey() {
    }

    public void set(long r, byte type) {
        this.r = r;
        this.type = type;
    }

    public long getR() {
        return r;
    }

    public byte getType() {
        return type;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(r);
        out.writeByte(type);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        r = in.readLong();
        type = in.readByte();
    }

    @Override
    public int compareTo(JoinKey other) {
        int byR = Long.compare(r, other.r);
        return byR != 0 ? byR : Byte.compare(type, other.type);
    }

    public static class GroupingComparator extends WritableComparator {

        public GroupingComparator() {
            super(JoinKey.class);
        }

        @Override
        public int compare(byte[] a, int aStart, int aLength,
                byte[] b, int bStart, int bLength) {
            return Long.compare(readLong(a, aStart), readLong(b, bStart));
        }
    }

    public static class SortComparator extends WritableComparator {

        public SortComparator() {
            super(JoinKey.class);
        }

        @Override
        public int compare(byte[] a, int aStart, int aLength,
                byte[] b, int bStart, int bLength) {
            int byR = Long.compare(readLong(a, aStart), readLong(b, bStart));
            if (byR != 0) {
                return byR;
            }
            return Byte.compare(a[aStart + 8], b[bStart + 8]);
        }
    }

    public static class ByRPartitioner<V> extends Partitioner<JoinKey, V> {

        @Override
        public int getPartition(JoinKey key, V value, int numPartitions) {
            return Math.floorMod(
                    Long.hashCode(key.getR()),
                    numPartitions
            );
        }
    }

}
