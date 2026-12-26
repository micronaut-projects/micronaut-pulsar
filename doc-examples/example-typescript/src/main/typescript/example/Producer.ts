import { PulsarProducer, PulsarProducerClient } from "java:io.micronaut.pulsar.annotation";
import { MessageId } from "java:org.apache.pulsar.client.api";
import { provided } from "micronaut";

@PulsarProducerClient // <1>
export abstract class Producer {

    @PulsarProducer({ topic: "persistent://public/default/messages-typescript-docs", producerName: "typescript-test-producer" }) // <2>
    send(message: string): Promise<MessageId> { return provided(); } // <3>

    @PulsarProducer({ topic: "persistent://public/default/messages-typescript-docs", producerName: "b-typescript-test-producer" })
    sendBlocking(message: string): void { return provided(); } // <4>
}
