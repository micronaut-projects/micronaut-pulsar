import { PulsarConsumer, PulsarProducer, PulsarSubscription } from "java:io.micronaut.pulsar.annotation";
import { TaskExecutors } from "java:io.micronaut.scheduling";
import { ExecuteOn } from "java:io.micronaut.scheduling.annotation";
import { SubscriptionType } from "java:org.apache.pulsar.client.api";

@PulsarSubscription({ subscriptionName: "pulsar-tstest-subscription", subscriptionType: SubscriptionType.Shared }) // <1>
@ExecuteOn(TaskExecutors.BLOCKING) // <2>
export class ConsumerProducer {

    @PulsarConsumer({ topic: "persistent://public/default/messages-typescript-docs", consumerName: "shared-consumer-tstester" }) // <3>
    messagePrinter(message: string): void { // <4>
        const changed = this.report(message);
        // ...
    }

    @PulsarProducer({ topic: "persistent://public/default/reports-typescript-docs", producerName: "report-producer-typescript" }) // <5>
    report(message: string): string { // <6>
        return `Reporting message ${message}`; // <7>
    }
}
