import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Share group consumers (KIP-932) for kvbench. Kept apart from KvLoad because KafkaShareConsumer does not
 * exist in older client libraries; it is only compiled where the class is there.
 *
 *   KvShare consume bootstrap= topic= consumers= group= prop.KEY=VALUE
 *
 * Every poll acknowledges the records of the poll before it (implicit acknowledgement). Output: the same
 * once-a-second JSON lines as KvLoad; "h" is the time from the record's timestamp to delivery.
 */
public class KvShare {
    public static void main(String[] args) throws Exception {
        if (args.length < 1 || !args[0].equals("consume")) throw new IllegalArgumentException("usage: KvShare consume key=value ...");
        for (int i = 1; i < args.length; i++) {
            int eq = args[i].indexOf('=');
            String k = args[i].substring(0, eq), v = args[i].substring(eq + 1);
            if (k.startsWith("prop.")) KvLoad.EXTRA.put(k.substring(5), v); else KvLoad.A.put(k, v);
        }
        int consumers = KvLoad.argInt("consumers", 1);
        String topic = KvLoad.need("topic"), group = KvLoad.arg("group", "kv-share");
        for (int c = 0; c < consumers; c++) {
            final int id = c;
            Thread t = new Thread(() -> {
                Properties p = new Properties();
                p.put("bootstrap.servers", KvLoad.need("bootstrap"));
                p.put("key.deserializer", ByteArrayDeserializer.class.getName());
                p.put("value.deserializer", ByteArrayDeserializer.class.getName());
                p.put("client.id", "kv-s-" + id);
                p.put("group.id", group);
                p.putAll(KvLoad.EXTRA);
                KvLoad.Stats st = new KvLoad.Stats();
                try (KafkaShareConsumer<byte[], byte[]> consumer = new KafkaShareConsumer<>(p)) {
                    consumer.subscribe(Collections.singletonList(topic));
                    while (true) {
                        ConsumerRecords<byte[], byte[]> rs = consumer.poll(Duration.ofMillis(200));
                        long now = System.currentTimeMillis(), bytes = 0;
                        for (ConsumerRecord<byte[], byte[]> r : rs) {
                            bytes += r.serializedValueSize();
                            st.h[KvLoad.bucket((now - r.timestamp()) * 1000)]++;
                        }
                        st.n += rs.count();
                        st.b += bytes;
                    }
                } catch (Throwable e) {
                    KvLoad.fail("share consumer " + id, e);
                }
            }, "kv-share-" + c);
            t.setDaemon(true);
            t.start();
        }
        KvLoad.report(null);
    }
}
