package dsp.hw2;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

public class RStats implements Writable {

    //this class holds those four statistics:
    private long n0;
    private long t01;
    private long n1;
    private long t10;

    public RStats() {
    }

    public void set(long n0, long t01, long n1, long t10) {
        this.n0 = n0;
        this.t01 = t01;
        this.n1 = n1;
        this.t10 = t10;
    }

    public void add(RStats other) {
        n0 += other.n0;
        t01 += other.t01;
        n1 += other.n1;
        t10 += other.t10;
    }

    public long getN0() {
        return n0;
    }

    public long getT01() {
        return t01;
    }

    public long getN1() {
        return n1;
    }

    public long getT10() {
        return t10;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(n0);
        out.writeLong(t01);
        out.writeLong(n1);
        out.writeLong(t10);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        n0 = in.readLong();
        t01 = in.readLong();
        n1 = in.readLong();
        t10 = in.readLong();
    }
}
