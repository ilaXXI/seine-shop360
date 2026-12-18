package seineshop

import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicInteger
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions._

class ExternalTest {
  @Test def transientHttpFailureIsRetriedAndThenCached(): Unit = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val calls = new AtomicInteger(0)
    server.createContext("/source", exchange => {
      val code = if (calls.incrementAndGet() == 1) 503 else 200
      val content = "source de test".getBytes(java.nio.charset.StandardCharsets.UTF_8)
      exchange.sendResponseHeaders(code, content.length.toLong)
      exchange.getResponseBody.write(content)
      exchange.close()
    })
    server.start()
    try {
      val dir = Files.createTempDirectory(Path.of("target"), "http-test-")
      val file = dir.resolve("source.txt")
      val url = s"http://127.0.0.1:${server.getAddress.getPort}/source"
      External.download(url, file)
      assertEquals("source de test", Files.readString(file))
      assertEquals(2, calls.get())
      External.download(url, file)
      assertEquals(2, calls.get(), "Le cache ne doit pas interroger à nouveau le serveur")
      assertTrue(Files.readString(Path.of(file.toString + ".source.txt")).contains(url))
      assertFalse(Files.exists(dir.resolve("source.txt.part")))
    } finally server.stop(0)
  }

  @Test def timeoutMentionsUrlAndDoesNotPoisonCache(): Unit = {
    // Un port ouvert qui ne répond pas permet de tester un vrai timeout, sans service externe.
    val socket = new java.net.ServerSocket(0, 10, java.net.InetAddress.getByName("127.0.0.1"))
    try {
      val dir = Files.createTempDirectory(Path.of("target"), "http-failure-")
      val file = dir.resolve("source.txt")
      val url = s"http://127.0.0.1:${socket.getLocalPort}/source"
      val error = assertThrows(classOf[java.io.IOException],
        () => External.download(url, file, java.time.Duration.ofMillis(300)))
      assertTrue(error.getMessage.contains(url))
      assertFalse(Files.exists(file))
    } finally socket.close()
  }
}
