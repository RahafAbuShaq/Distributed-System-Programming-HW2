package dsp.hw2;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;

public class JoinValue implements Writable {

    public static final byte STATS = 0;
    public static final byte TRIGRAM = 1;

    private byte type;
    private final RStats stats = new RStats();
    private final Text trigram = new Text();
    private long count0;
    private long count1;

    public JoinValue() {
    }

    public void setStats(RStats value) {
        type = STATS;
        stats.set(value.getN0(), value.getT01(), value.getN1(), value.getT10());
    }

    public void setTrigram(String wordSequence, long c0, long c1) {
        type = TRIGRAM;
        trigram.set(wordSequence);
        count0 = c0;
        count1 = c1;
    }

    public byte getType() {
        return type;
    }

    public RStats getStats() {
        return stats;
    }

    public String getTrigram() {
        return trigram.toString();
    }

    public long getCount0() {
        return count0;
    }

    public long getCount1() {
        return count1;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeByte(type);

        if (type == STATS) {
            stats.write(out);
        } else if (type == TRIGRAM) {
            trigram.write(out);
            out.writeLong(count0);
            out.writeLong(count1);
        } else {
            throw new IOException("Unknown JoinValue type: " + type);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        type = in.readByte();

        if (type == STATS) {
            stats.readFields(in);
        } else if (type == TRIGRAM) {
            trigram.readFields(in);
            count0 = in.readLong();
            count1 = in.readLong();
        } else {
            throw new IOException("Unknown JoinValue type: " + type);
        }
    }
}
