/*
 * Client side of the "broker" case: the same records as the direct harness, but through a real broker.
 *   load    create topics with cleanup.policy=delete, produce, then roll the active segment with one extra record
 *   compact switch every topic to cleanup.policy=compact: only now may the broker's cleaner touch them
 *   verify  read the topics back and check that exactly the last record of every key is left
 */
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.storage.internals.log.CompactionBench;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

public class BrokerCheck {

    static void alter(Admin admin, int topics, Map<String, String> configs) throws Exception {
        Map<ConfigResource, Collection<AlterConfigOp>> ops = new HashMap<>();
        List<AlterConfigOp> list = new ArrayList<>();
        configs.forEach((k, v) -> list.add(new AlterConfigOp(new ConfigEntry(k, v), AlterConfigOp.OpType.SET)));
        for (int t = 0; t < topics; t++)
            ops.put(new ConfigResource(ConfigResource.Type.TOPIC, "kc" + t), list);
        admin.incrementalAlterConfigs(ops).all().get();
    }

    public static void main(String[] argv) throws Exception {
        String bootstrap = argv[1];
        int topics = Integer.parseInt(argv[2]);
        int size = Integer.parseInt(argv[3]);
        long records = Long.parseLong(argv[4]);
        double dup = Double.parseDouble(argv[5]);
        String comp = argv[6];
        String batch = argv[7];
        String segment = argv[8];
        CompactionBench.Spec spec = new CompactionBench.Spec(size, records, dup, 0);
        switch (argv[0]) {
            case "load" -> load(bootstrap, topics, records, comp, batch, segment, spec);
            case "compact" -> {
                try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                    alter(admin, topics, Map.of("cleanup.policy", "compact", "min.cleanable.dirty.ratio", "0.001"));
                }
            }
            case "verify" -> verify(bootstrap, topics, records, spec);
            default -> throw new IllegalArgumentException(argv[0]);
        }
    }

    static void load(String bootstrap, int topics, long records, String comp, String batch, String segment,
                     CompactionBench.Spec spec) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            List<NewTopic> list = new ArrayList<>();
            for (int t = 0; t < topics; t++)
                list.add(new NewTopic("kc" + t, 1, (short) 1).configs(Map.of("cleanup.policy", "delete", "retention.ms", "-1",
                    "segment.bytes", segment)));
            admin.createTopics(list).all().get();
            Map<String, Object> pc = Map.of("bootstrap.servers", bootstrap, "compression.type", comp, "batch.size", batch,
                "linger.ms", "50", "buffer.memory", String.valueOf(64L << 20),
                "key.serializer", ByteArraySerializer.class.getName(), "value.serializer", ByteArraySerializer.class.getName());
            AtomicReference<Exception> error = new AtomicReference<>();
            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(pc)) {
                for (long o = 0; o < records && error.get() == null; o++) {
                    byte[] key = new byte[16];
                    byte[] value = new byte[spec.valueSize()];
                    spec.fillKey(key, o);
                    spec.fillValue(value, o);
                    for (int t = 0; t < topics; t++) {
                        producer.send(new ProducerRecord<>("kc" + t, 0, key, value), (m, e) -> {
                            if (e != null)
                                error.set(e);
                        });
                    }
                }
                producer.flush();
                // The cleaner never touches the active segment: make the next record roll it.
                alter(admin, topics, Map.of("segment.ms", "1"));
                Thread.sleep(1000);
                for (int t = 0; t < topics; t++)
                    producer.send(new ProducerRecord<>("kc" + t, 0, "roll".getBytes(), "roll".getBytes())).get();
            }
            if (error.get() != null)
                throw error.get();
            alter(admin, topics, Map.of("segment.ms", String.valueOf(Long.MAX_VALUE)));
        }
        System.out.println("loaded " + topics + " x " + records + " records");
    }

    static void verify(String bootstrap, int topics, long records, CompactionBench.Spec spec) {
        long[] last = new long[(int) spec.keyCount()];
        byte[] k = new byte[16];
        for (long o = 0; o < records; o++)
            last[(int) spec.keyAt(o)] = o;
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap,
                "key.deserializer", ByteArrayDeserializer.class.getName(), "value.deserializer", ByteArrayDeserializer.class.getName(),
                "fetch.max.bytes", "104857600", "max.partition.fetch.bytes", "10485760", "max.poll.records", "20000"))) {
            for (int t = 0; t < topics; t++) {
                TopicPartition tp = new TopicPartition("kc" + t, 0);
                consumer.assign(List.of(tp));
                consumer.seekToBeginning(List.of(tp));
                long end = consumer.endOffsets(List.of(tp)).get(tp);
                if (end != records + 1)
                    throw new IllegalStateException(tp + " ends at " + end + ", expected " + (records + 1));
                long seen = 0;
                while (consumer.position(tp) < end) {
                    for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofSeconds(5))) {
                        if (r.offset() == records)
                            continue;                  // the record that rolled the segment
                        spec.fillKey(k, r.offset());
                        byte[] v = new byte[r.value().length];
                        spec.fillValue(v, r.offset());
                        if (!Arrays.equals(k, r.key()) || !Arrays.equals(v, r.value()))
                            throw new IllegalStateException(tp + ": record content differs at offset " + r.offset());
                        if (last[(int) spec.keyAt(r.offset())] != r.offset())
                            throw new IllegalStateException(tp + ": stale record survived at offset " + r.offset());
                        seen++;
                    }
                }
                if (seen != spec.keyCount())
                    throw new IllegalStateException(tp + ": " + seen + " records left, expected " + spec.keyCount());
            }
        }
        System.out.println("verified " + topics + " topic(s): the last record of each of the " + spec.keyCount() + " keys, and nothing else, is left");
    }
}
