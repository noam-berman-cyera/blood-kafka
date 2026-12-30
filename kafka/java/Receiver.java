import java.util.*;
import org.apache.kafka.common.metrics.*;
import org.apache.kafka.server.telemetry.*;
import org.apache.kafka.shaded.io.opentelemetry.proto.metrics.v1.*;

/** A plugin for a broker that prints what clients push: one line per push, and one per metric in it. */
public class Receiver implements MetricsReporter, ClientTelemetryExporterProvider, ClientTelemetryExporter {
    @Override public void init(List<KafkaMetric> metrics) {}
    @Override public void metricChange(KafkaMetric metric) {}
    @Override public void metricRemoval(KafkaMetric metric) {}
    @Override public void close() {}
    @Override public void configure(Map<String, ?> configs) {}
    @Override public ClientTelemetryExporter clientTelemetryExporter() { return this; }

    @Override
    public synchronized void exportMetrics(ClientTelemetryContext context, ClientTelemetryPayload payload) {
        String client = context.authorizableRequestContext().clientId();
        try {
            byte[] data = new byte[payload.data().remaining()];
            payload.data().duplicate().get(data);
            var all = MetricsData.parseFrom(data).getResourceMetricsList();
            // The parser takes fields in any order, so compare with what it would write itself.
            boolean same = Arrays.equals(data, MetricsData.parseFrom(data).toByteArray());
            System.out.println("PUSH\t" + client + "\t" + payload.clientInstanceId() + "\tlast=" + payload.isTerminating() + "\tcanonical=" + same + "\t" + all.size());
            for (var one : all) {
                StringJoiner labels = new StringJoiner(",");
                one.getResource().getAttributesList().forEach(a -> labels.add(a.getKey() + "=" + a.getValue().getStringValue()));
                Metric m = one.getScopeMetrics(0).getMetrics(0);
                NumberDataPoint p = m.hasSum() ? m.getSum().getDataPoints(0) : m.getGauge().getDataPoints(0);
                TreeSet<String> tags = new TreeSet<>();
                p.getAttributesList().forEach(a -> tags.add(a.getKey() + "=" + a.getValue().getStringValue()));
                String kind = m.hasSum() ? m.getSum().getAggregationTemporality().name().replaceFirst(".*_", "") + (m.getSum().getIsMonotonic() ? "+" : "") : "GAUGE";
                System.out.println("METRIC\t" + client + "\t" + m.getName() + "\t" + String.join(",", tags) + "\t" + labels + "\t" + kind + "\t" + (p.hasAsInt() ? "whole " + p.getAsInt() : p.getAsDouble()));
            }
        } catch (Exception e) {
            System.out.println("PUSH\t" + client + "\tbroken: " + e);
        }
    }
}
