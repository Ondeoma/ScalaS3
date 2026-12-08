package scalas3.meta

import scodec.bits.ByteVector

import scala.concurrent.duration.FiniteDuration

/** 統合の判定で、区間の中身を LSM から数えた結果の控え（RangeManager.mergeCheckBytes が使う）。
  *
  * 墓石の多い区間は、インデックスからの見積もりが mergeBytes を超えるので、中身を数え直す（ディスクから最大 mergeBytes 読む）。
  * 書き込みの少ないクラスタでも、それをレンジの数だけ毎回行うと CPU を使い続けるので、見積もりが前回と同じ（＝その区間に
  * 書き込みもコンパクションもなかった）間は、前回の数を使う。見積もりが同じでも中身が違うことがまれにありうるので、
  * ttl を過ぎたら数え直す。結果は「統合を試すか」の判断にだけ使い、統合する量は統合のときに数え直すので、外れても
  * 統合が遅れるか、試して見送るだけで済む。
  */
final case class LiveCounts(ttl: FiniteDuration, entries: Map[(ByteVector, Option[ByteVector]), LiveCounts.Entry] = Map.empty):
  import LiveCounts.Entry

  /** 使える控え（見積もりが同じで、ttl を過ぎていない）があれば、その数。 */
  def lookup(start: ByteVector, end: Option[ByteVector], estimate: Long, now: FiniteDuration): Option[Long] =
    entries.get((start, end)).collect { case e if e.estimate == estimate && now - e.at < ttl => e.live }

  /** 数えた結果を控える（ttl を過ぎた控えは捨てる。統合や分割で消えた区間の控えが残り続けないように）。 */
  def record(start: ByteVector, end: Option[ByteVector], estimate: Long, live: Long, now: FiniteDuration): LiveCounts =
    copy(entries = entries.filter((_, e) => now - e.at < ttl).updated((start, end), Entry(estimate, live, now)))

object LiveCounts:
  final case class Entry(estimate: Long, live: Long, at: FiniteDuration)
