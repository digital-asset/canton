// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.provider.jce

import cats.syntax.either.*
import org.bouncycastle.asn1.DERNull
import org.bouncycastle.asn1.pkcs.{PKCSObjectIdentifiers, PrivateKeyInfo}
import org.bouncycastle.asn1.x509.AlgorithmIdentifier
import org.bouncycastle.openssl.PKCS8Generator
import org.bouncycastle.openssl.jcajce.{JcaPEMWriter, JceOpenSSLPKCS8EncryptorBuilder}

import java.io.StringWriter

/** Encrypts a private key as a standard PKCS#8 file, which tools such as `openssl` read with the
  * password. This is not the password-based encryption that Canton uses for its own key exports,
  * see [[JcePasswordBasedEncryption]]: it is for keys that leave Canton.
  */
object JcePkcs8Encryption {

  // PBES2 with PBKDF2-HMAC-SHA256 and AES-256-CBC, which is what
  // `openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256` writes
  private val iterations = 600000

  /** @param pkcs8
    *   the private key as unencrypted PKCS#8 in DER format
    * @return
    *   the encrypted key in PEM format, with the label `ENCRYPTED PRIVATE KEY`
    */
  def encryptToPem(pkcs8: Array[Byte], password: String): Either[String, String] =
    Either
      .catchNonFatal {
        val encryptor = new JceOpenSSLPKCS8EncryptorBuilder(PKCS8Generator.AES_256_CBC)
          .setPRF(
            new AlgorithmIdentifier(PKCSObjectIdentifiers.id_hmacWithSHA256, DERNull.INSTANCE)
          )
          .setIterationCount(iterations)
          .setPassword(password.toCharArray)
          // AES/CBC/PKCS7Padding is not in the providers of the JDK, and Security.addProvider
          // can't be relied on in a console
          .setProvider(JceSecurityProvider.bouncyCastleProvider)
          .build()
        val out = new StringWriter()
        val writer = new JcaPEMWriter(out)
        try writer.writeObject(new PKCS8Generator(PrivateKeyInfo.getInstance(pkcs8), encryptor))
        finally writer.close()
        out.toString
      }
      .leftMap(err => s"Can't encrypt the private key as PKCS#8: $err")
}
