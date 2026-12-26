package example

import io.micronaut.pulsar.annotation.PulsarReader
import jakarta.inject.Singleton
import org.apache.pulsar.client.api.{Message, Reader}

import java.util.concurrent.CompletableFuture

@Singleton
class ReaderExample(
  @PulsarReader(value = "persistent://public/default/messages", readerName = "simple-scala-reader") // <1>
  reader: Reader[String] // <2>
):

  def readNext(): CompletableFuture[Message[String]] = // <3>
    reader.readNextAsync() // <4>
