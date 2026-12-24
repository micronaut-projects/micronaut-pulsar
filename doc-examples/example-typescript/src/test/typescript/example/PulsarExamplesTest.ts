import { PulsarConsumerRegistry } from "java:io.micronaut.pulsar";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { TimeUnit } from "java:java.util.concurrent";
import { Consumer, PulsarClient, SubscriptionInitialPosition } from "java:org.apache.pulsar.client.api";
import { StringSchema } from "java:org.apache.pulsar.client.impl.schema";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { ConsumerProducer } from "./ConsumerProducer";
import { Producer } from "./Producer";
import { ReaderExample } from "./ReaderExample";

@MicronautTest({ environments: ["pulsar"] })
@ExecuteOn(TaskExecutors.BLOCKING)
export class PulsarExamplesTest {
    @Inject private readonly producer!: Producer;

    @Inject private readonly consumerProducer!: ConsumerProducer;

    @Inject private readonly readerExample!: ReaderExample;

    @Inject private readonly pulsarClient!: PulsarClient;

    @Inject private readonly consumers!: PulsarConsumerRegistry;

    @Test
    async testProducer(): Promise<void> {
        const messages = this.subscribe("persistent://public/default/messages-typescript-docs", "pulsar-tstest-messages");
        try {
            const messageId = await this.producer.send("hello");
            Assertions.assertNotNull(messageId);
            this.producer.sendBlocking("world");

            this.receive(messages, ["hello", "world"]);
        } finally {
            messages.close();
        }
    }

    @Test
    testProducerMethodOfABean(): void {
        const reports = this.subscribe("persistent://public/default/reports-typescript-docs", "pulsar-tstest-reports");
        try {
            Assertions.assertEquals("Reporting message report", this.consumerProducer.report("report"));

            this.receive(reports, ["report"]);
        } finally {
            reports.close();
        }
    }

    @Test
    testConsumer(): void {
        const reports = this.subscribe("persistent://public/default/reports-typescript-docs", "pulsar-tstest-consumer-reports");
        try {
            this.awaitConsumer("shared-consumer-tstester");
            this.producer.sendBlocking("consumed");

            this.receive(reports, ["consumed"]);
        } finally {
            reports.close();
        }
    }

    @Test
    async testReader(): Promise<void> {
        const messages = this.pulsarClient.newProducer(new StringSchema())
            .topic("persistent://public/default/messages")
            .producerName("typescript-reader-test-producer")
            .create();
        try {
            const messageId = messages.send("read me");
            const message = await this.within(60, this.readerExample.readNext());
            Assertions.assertEquals(messageId, message.getMessageId());
            Assertions.assertEquals("read me", message.getValue());
        } finally {
            messages.close();
        }
    }

    /** Fails if the result takes longer: a read waits for a message for as long as there is none. */
    private async within<T>(seconds: number, result: Promise<T>): Promise<T> {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const timeout = new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new Error(`No result in ${seconds} seconds`)), seconds * 1000);
        });
        try {
            return await Promise.race([result, timeout]);
        } finally {
            clearTimeout(timer);
        }
    }

    /** Waits for a consumer of the samples: it subscribes in the background and misses what was sent before. */
    private awaitConsumer(name: string): void {
        const end = Date.now() + 60_000;
        while (!this.consumers.getConsumers().values().stream().anyMatch(consumer => consumer.getConsumerName() === name)) {
            if (Date.now() > end) {
                throw new Error(`Consumer ${name} did not subscribe`);
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
    }

    private subscribe(topic: string, subscriptionName: string): Consumer<string> {
        return this.pulsarClient.newConsumer(new StringSchema())
            .topic(topic)
            .subscriptionName(subscriptionName)
            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
            .subscribe();
    }

    /** Receives messages until every expected value has been received: other tests publish to the same topics. */
    private receive(consumer: Consumer<string>, expected: string[]): void {
        const received: string[] = [];
        while (!expected.every(value => received.includes(value))) {
            const message = consumer.receive(60, TimeUnit.SECONDS);
            if (message === null) {
                throw new Error(`Expected ${expected} but received ${received}`);
            }
            consumer.acknowledge(message);
            received.push(message.getValue());
        }
    }
}
