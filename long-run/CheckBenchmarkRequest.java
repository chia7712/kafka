import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/** 不看時間，直接數 benchmark 產生的 JSON 裡有幾個 topic、幾個 partition，和參數對不對得上。 */
public class CheckBenchmarkRequest {
    public static void main(String[] args) throws Exception {
        for (var name : new String[] {"ProduceRequestBenchmark", "ListOffsetRequestBenchmark"}) {
            for (var topics : new int[] {10, 500, 1000}) {
                for (var partitions : new int[] {3, 10, 20}) {
                    var type = Class.forName("org.apache.kafka.jmh.common." + name);
                    var bench = type.getDeclaredConstructor().newInstance();
                    set(bench, "topicCount", topics);
                    set(bench, "partitionCount", partitions);
                    type.getMethod("setup").invoke(bench);
                    var json = (String) type.getMethod("testRequestToJson").invoke(bench);
                    JsonNode root = new ObjectMapper().readTree(json);
                    var produce = name.startsWith("Produce");
                    var list = root.get(produce ? "topicData" : "topics");
                    int count = 0, wrong = 0;
                    for (var topic : list) {
                        var seen = new java.util.TreeSet<Integer>();
                        for (var p : topic.get(produce ? "partitionData" : "partitions")) {
                            count++;
                            seen.add(p.get(produce ? "index" : "partitionIndex").asInt());
                        }
                        if (seen.size() != partitions || seen.first() != 0 || seen.last() != partitions - 1) wrong++;
                    }
                    System.out.printf("%s,%d,%d,%d,%d,%d,%d%n", name, topics, partitions, list.size(), count, wrong, json.length());
                    if (topics == 10 && partitions == 3)
                        System.err.println(name + " " + json.substring(0, Math.min(400, json.length())));
                }
            }
        }
    }

    private static void set(Object target, String field, int value) throws Exception {
        var f = target.getClass().getDeclaredField(field);
        f.setAccessible(true);
        f.setInt(target, value);
    }
}
