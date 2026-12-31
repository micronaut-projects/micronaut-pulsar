package example

import io.micronaut.pulsar.annotation.{PulsarConsumer, PulsarProducer, PulsarSubscription}
import org.apache.pulsar.client.api.SubscriptionType

import java.util.concurrent.CompletableFuture

@PulsarSubscription(subscriptionName = "pulsar-scala-test-subscription", subscriptionType = SubscriptionType.Shared) // <1>
class ConsumerProducer: // <2>

  @PulsarConsumer(topic = "persistent://public/default/messages-scala-docs", consumerName = "shared-consumer-scala-tester") // <3>
  def messagePrinter(message: String): Unit = // <4>
    val changed = report(message).get()
    // ...

  @PulsarProducer(topic = "persistent://public/default/reports-scala-docs", producerName = "report-producer-scala") // <5>
  def report(message: String): CompletableFuture[String] = // <6>
    CompletableFuture.supplyAsync(() => s"Reporting message $message") // <7>
