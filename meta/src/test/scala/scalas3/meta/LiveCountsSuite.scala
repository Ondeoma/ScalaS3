package scalas3.meta

import munit.FunSuite
import scodec.bits.ByteVector

import scala.concurrent.duration.*

class LiveCountsSuite extends FunSuite:
  private val a = ByteVector(1)
  private val b = Some(ByteVector(2))

  test("見積もりが同じで ttl の内なら、前回の数を使う"):
    val c = LiveCounts(30.minutes).record(a, b, estimate = 5000, live = 100, now = 1.minute)
    assertEquals(c.lookup(a, b, 5000, 2.minutes), Some(100L))
    assertEquals(c.lookup(a, b, 5000, 30.minutes), Some(100L))

  test("見積もりが変わったら（書き込み・コンパクション）、数え直す"):
    val c = LiveCounts(30.minutes).record(a, b, 5000, 100, 1.minute)
    assertEquals(c.lookup(a, b, 5001, 2.minutes), None)

  test("ttl を過ぎたら、数え直す"):
    val c = LiveCounts(30.minutes).record(a, b, 5000, 100, 1.minute)
    assertEquals(c.lookup(a, b, 5000, 31.minutes), None)

  test("区間が違えば別の控え（分割・統合で区間が変わったら数え直す）"):
    val c = LiveCounts(30.minutes).record(a, b, 5000, 100, 1.minute)
    assertEquals(c.lookup(a, None, 5000, 2.minutes), None)
    assertEquals(c.lookup(ByteVector(0), b, 5000, 2.minutes), None)

  test("ttl を過ぎた控えは、次に控えるときに捨てる"):
    val c = LiveCounts(30.minutes).record(a, b, 5000, 100, 1.minute).record(ByteVector(3), None, 7000, 200, 40.minutes)
    assertEquals(c.entries.keySet, Set[(ByteVector, Option[ByteVector])]((ByteVector(3), None)))

  test("ttl が 0 なら使い回さない"):
    val c = LiveCounts(Duration.Zero).record(a, b, 5000, 100, 1.minute)
    assertEquals(c.lookup(a, b, 5000, 1.minute), None)
