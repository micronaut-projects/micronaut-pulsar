import { PulsarReader } from "java:io.micronaut.pulsar.annotation";
import { Inject, Singleton } from "java:jakarta.inject";
import { Message, Reader } from "java:org.apache.pulsar.client.api";

@Singleton
export class ReaderExample {

    @Inject
    @PulsarReader({ value: "persistent://public/default/messages", readerName: "simple-ts-reader" }) // <1>
    private readonly reader!: Reader<string>; // <2>

    async readNext(): Promise<Message<string>> { // <3>
        return await this.reader.readNextAsync(); // <4>
    }
}
