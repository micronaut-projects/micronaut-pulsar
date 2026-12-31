package example

import io.micronaut.pulsar.annotation.{PulsarProducer, PulsarProducerClient}
import org.apache.pulsar.client.api.MessageId

import java.util.concurrent.CompletableFuture

@PulsarProducerClient // <1>
trait Producer:

  @PulsarProducer(topic = "persistent://public/default/messages-scala-docs", producerName = "scala-test-producer") // <2>
  def send(message: String): CompletableFuture[MessageId] // <3>

  @PulsarProducer(topic = "persistent://public/default/messages-scala-docs", producerName = "b-scala-test-producer")
  def sendBlocking(message: String): Unit // <4>
