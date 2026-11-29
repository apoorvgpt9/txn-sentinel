package sentinel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.flink.table.api.dataview.ListView;
import org.apache.flink.table.functions.AggregateFunction;

/**
 * MEDIAN(DOUBLE) aggregate for Flink SQL, used by rule R4 over a 30-day RANGE OVER window.
 * Flink 1.20 has no built-in median/percentile; retract() makes it usable in bounded OVER windows.
 */
public class Median extends AggregateFunction<Double, Median.Acc> {
    public static class Acc {
        public ListView<Double> values = new ListView<>();
    }

    @Override
    public Acc createAccumulator() {
        return new Acc();
    }

    public void accumulate(Acc acc, Double v) throws Exception {
        if (v != null) acc.values.add(v);
    }

    public void retract(Acc acc, Double v) throws Exception {
        if (v != null) acc.values.remove(v);
    }

    @Override
    public Double getValue(Acc acc) {
        List<Double> xs = new ArrayList<>();
        try {
            for (Double d : acc.values.get()) xs.add(d);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        if (xs.isEmpty()) return null;
        Collections.sort(xs);
        int n = xs.size();
        return n % 2 == 1 ? xs.get(n / 2) : (xs.get(n / 2 - 1) + xs.get(n / 2)) / 2.0;
    }
}
