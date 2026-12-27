package kafka.server
import org.apache.kafka.common.test.api._
@ClusterTestDefaults(types = Array(Type.KRAFT), brokers = 1, serverProperties = Array(new ClusterConfigProperty(key = "group.share.assignment.interval.ms", value = "0"), new ClusterConfigProperty(key = "group.share.assignor.offload.enable", value = "false"), new ClusterConfigProperty(key = "group.share.persister.class.name", value = ""))) class SD(c: org.apache.kafka.common.test.ClusterInstance) extends ShareGroupHeartbeatRequestTest(c) { override protected def hook(): Unit = Thread.sleep(1500) }
