// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import cats.Order
import cats.syntax.either.*
import cats.syntax.eq.*
import com.digitalasset.canton.config.RequireTypes.NonNegativeInt
import com.digitalasset.canton.serialization.{
  DefaultDeserializationError,
  DeserializationError,
  MaxByteToDecompressExceeded,
}
import com.github.luben.zstd.Zstd
import com.google.protobuf.ByteString

import java.io.{EOFException, FilterInputStream, IOException, InputStream, OutputStream}
import java.util.zip.ZipException
import scala.annotation.tailrec

object ByteStringUtil {

  /** Lexicographic ordering on [[com.google.protobuf.ByteString]]s */
  val orderByteString: Order[ByteString] = new Order[ByteString] {
    override def compare(x: ByteString, y: ByteString): Int = {
      val iterX = x.iterator()
      val iterY = y.iterator()

      @tailrec def go(): Int =
        if (iterX.hasNext) {
          if (iterY.hasNext) {
            val cmp = iterX.next().compareTo(iterY.next())
            if (cmp === 0) go() else cmp
          } else 1
        } else if (iterY.hasNext) -1
        else 0

      go()
    }
  }

  val orderingByteString: Ordering[ByteString] = orderByteString.toOrdering

  /** Default zstd compression level (5), see analysis and outcomes in
    * [[https://github.com/DACH-NY/canton/issues/34653]]. Valid levels range from negative "fast"
    * levels up to 22: higher levels compress better but slower.
    */
  val DefaultZstdCompressionLevel: Int = 5

  def compressZstd(bytes: ByteString, level: Int = DefaultZstdCompressionLevel): ByteString =
    ByteString.copyFrom(Zstd.compress(bytes.toByteArray, level))

  /** Decompresses a zstd frame produced by [[compressZstd]]. All such frames declare the content
    * size in the frame header, so the limit is enforced before any allocation and the output buffer
    * is sized exactly. Frames without a declared content size (e.g. produced by streaming
    * compressors) are not supported and fail with a deserialization error unless empty.
    */
  def decompressZstd(
      bytes: ByteString,
      maxBytesLimit: MaxBytesToDecompress,
  ): Either[DeserializationError, ByteString] = {
    val limit = maxBytesLimit.limit.value
    val input = bytes.toByteArray
    Either
      .catchNonFatal {
        // Negative values signal an unknown content size (absent from the frame header); clamp
        // to 0 so that the decompress call below fails cleanly on non-empty content.
        val size = Zstd.getFrameContentSize(input).max(0L)
        if (size > limit.toLong)
          Left(maxBytesExceededError(size, limit))
        else
          Right(ByteString.copyFrom(Zstd.decompress(input, size.toInt)))
      }
      .leftMap(errorMapping)
      .flatten
  }

  def maxBytesExceededError(size: Long, limit: Int): MaxByteToDecompressExceeded =
    MaxByteToDecompressExceeded(
      s"Max bytes to decompress is exceeded. The size is $size bytes and the limit is $limit bytes."
    )

  /** Copies `n` bytes from in to out. Returns false if the input contained more than `n` bytes.
    *
    * Up to (n + 1) bytes may in fact be copied.
    */
  @tailrec
  def copyNBuffered(n: Int, buffer: Array[Byte], in: InputStream, out: OutputStream): Boolean =
    if (n < 0) false
    else {
      val readCount = (n + 1).max(1) // +1 to detect input exhaustion, max(1) to avoid int overflow
      in.read(buffer, 0, buffer.length.min(readCount)) match {
        case -1 => true
        case count =>
          out.write(buffer, 0, count)
          copyNBuffered(n - count, buffer, in, out)
      }
    }

  /** Wraps `in` so that reading strictly more than `maxBytes` total bytes throws an
    * [[java.io.IOException]]. Streaming is preserved: bytes are counted, not buffered. Suitable for
    * bounding the decompressed size of an untrusted stream without materializing it.
    */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  def boundedInputStream(in: InputStream, maxBytes: Long): InputStream =
    new FilterInputStream(in) {
      // No need for AtomicLong since InputStreams are inherently single-threaded
      private var count = 0L
      private def check(read: Int): Unit =
        if (read > 0) {
          count += read
          if (count > maxBytes)
            throw new IOException(s"Decompressed size exceeds the limit of $maxBytes bytes")
        }
      override def read(): Int = {
        val b = super.read()
        check(if (b >= 0) 1 else 0)
        b
      }
      override def read(b: Array[Byte], off: Int, len: Int): Int = {
        val read = super.read(b, off, len)
        check(read)
        read
      }
    }

  /** Based on the final size we either truncate the bytes to fit in that size or pad with 0s
    */
  def padOrTruncate(bytes: ByteString, finalSize: NonNegativeInt): ByteString =
    if (finalSize === NonNegativeInt.zero)
      ByteString.EMPTY
    else {
      val padSize = finalSize.value - bytes.size()
      if (padSize > 0)
        bytes.concat(ByteString.copyFrom(new Array[Byte](padSize)))
      else if (padSize === 0) bytes
      else bytes.substring(0, bytes.size() + padSize)
    }

  def errorMapping(err: Throwable): DeserializationError =
    err match {
      // all exceptions that were observed when testing these methods (see also `GzipCompressionTests`)
      case ex: ZipException => DefaultDeserializationError(ex.getMessage)
      case _: EOFException =>
        DefaultDeserializationError("Compressed byte input ended too early")
      case error =>
        DefaultDeserializationError(error.getMessage)
    }
}
