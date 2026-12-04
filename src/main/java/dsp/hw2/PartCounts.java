package dsp.hw2;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

public class PartCounts implements Writable {

    private long count0;
    private long count1;

    public PartCounts() {
    }

    public PartCounts(long count0, long count1) {
        set(count0, count1);
    }

    public void set(long count0, long count1) {
        this.count0 = count0;
        this.count1 = count1;
    }

    public long getCount0() {
        return count0;
    }

    public long getCount1() {
        return count1;
    }

    public long getTotalCount() {
        return count0 + count1;
    }

    public void add(PartCounts other) {
        count0 += other.count0;
        count1 += other.count1;
    }

    @Override
    //write(...) converts count0 and count1 into bytes.
    public void write(DataOutput out) throws IOException {
        out.writeLong(count0);
        out.writeLong(count1);
    }

    @Override
    //readFields(...) reads those bytes back in the same order.
    public void readFields(DataInput in) throws IOException {
        count0 = in.readLong();
        count1 = in.readLong();
    }

}
