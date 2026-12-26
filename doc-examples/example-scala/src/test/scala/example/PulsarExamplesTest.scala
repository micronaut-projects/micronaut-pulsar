package example

import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import org.apache.pulsar.client.api.{Consumer, PulsarClient, SubscriptionInitialPosition}
import org.apache.pulsar.client.impl.schema.StringSchema
import org.junit.jupiter.api.Assertions.{assertEquals, assertNotNull}
import org.junit.jupiter.api.Test

import java.util.concurrent.TimeUnit.SECONDS
import scala.util.Using

@MicronautTest(environments = Array("pulsar"))
class PulsarExamplesTest(
  producer: Producer,
  consumerProducer: ConsumerProducer,
  readerExample: ReaderExample,
  pulsarClient: PulsarClient
):

  @Test
  def testProducer(): Unit =
    Using.resource(subscribe("messages-scala-docs", "pulsar-scala-messages")) { messages =>
      assertNotNull(producer.send("hello").get(30, SECONDS))
      producer.sendBlocking("world")

      receive(messages, "hello", "world")
    }

  @Test
  def testProducerMethodOfABean(): Unit =
    Using.resource(subscribe("reports-scala-docs", "pulsar-scala-reports")) { reports =>
      assertEquals("Reporting message report", consumerProducer.report("report").get(30, SECONDS))

      receive(reports, "report")
    }

  @Test
  def testConsumer(): Unit =
    Using.resource(subscribe("reports-scala-docs", "pulsar-scala-consumer-reports")) { reports =>
      producer.sendBlocking("consumed")

      receive(reports, "consumed")
    }

  @Test
  def testReader(): Unit =
    val newProducer = pulsarClient.newProducer(StringSchema())
      .topic("persistent://public/default/messages")
      .producerName("scala-reader-test-producer")
      .create()
    Using.resource(newProducer) { messages =>
      val messageId = messages.send("read me")
      val message = readerExample.readNext().get(60, SECONDS)
      assertEquals(messageId, message.getMessageId)
      assertEquals("read me", message.getValue)
    }

  private def subscribe(topic: String, subscriptionName: String): Consumer[String] =
    pulsarClient.newConsumer(StringSchema())
      .topic(s"persistent://public/default/$topic")
      .subscriptionName(subscriptionName)
      .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
      .subscribe()

  /** Receives messages until every expected value has arrived, as other tests publish to the same topics. */
  private def receive(consumer: Consumer[String], expected: String*): Unit =
    var missing = expected.toSet
    while missing.nonEmpty do
      val message = consumer.receive(60, SECONDS)
      assertNotNull(message, s"Did not receive $missing")
      consumer.acknowledge(message)
      missing -= message.getValue
