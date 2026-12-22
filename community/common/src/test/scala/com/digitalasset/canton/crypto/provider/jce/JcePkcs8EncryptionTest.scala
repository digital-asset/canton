// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.crypto.provider.jce

import com.digitalasset.canton.BaseTest
import org.bouncycastle.openssl.PEMParser
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8DecryptorProviderBuilder
import org.bouncycastle.pkcs.PKCS8EncryptedPrivateKeyInfo
import org.scalatest.wordspec.AnyWordSpec

import java.io.StringReader
import java.security.KeyPairGenerator
import scala.util.Try

class JcePkcs8EncryptionTest extends AnyWordSpec with BaseTest {

  private lazy val pkcs8: Array[Byte] =
    KeyPairGenerator.getInstance("Ed25519").generateKeyPair().getPrivate.getEncoded

  /** Reads the PEM as any PKCS#8 reader does, with the password */
  private def decrypt(pem: String, password: String): Try[Array[Byte]] = Try {
    val encrypted = new PEMParser(new StringReader(pem))
      .readObject()
      .asInstanceOf[PKCS8EncryptedPrivateKeyInfo]
    encrypted
      .decryptPrivateKeyInfo(
        new JceOpenSSLPKCS8DecryptorProviderBuilder()
          .setProvider(JceSecurityProvider.bouncyCastleProvider)
          .build(password.toCharArray)
      )
      .getEncoded
  }

  "JcePkcs8Encryption" should {
    "write an encrypted PKCS#8 PEM that gives back the key with the password" in {
      val pem = JcePkcs8Encryption.encryptToPem(pkcs8, "password").value

      pem should startWith("-----BEGIN ENCRYPTED PRIVATE KEY-----")
      pem.trim should endWith("-----END ENCRYPTED PRIVATE KEY-----")
      decrypt(pem, "password").success.value shouldBe pkcs8
    }

    "not give back the key with another password" in {
      val pem = JcePkcs8Encryption.encryptToPem(pkcs8, "password").value

      decrypt(pem, "another password").isFailure shouldBe true
    }

    "use a new salt every time" in {
      JcePkcs8Encryption.encryptToPem(pkcs8, "password").value should not be
        JcePkcs8Encryption.encryptToPem(pkcs8, "password").value
    }

    "refuse bytes that are not a PKCS#8 key" in {
      JcePkcs8Encryption.encryptToPem(Array[Byte](1, 2, 3), "password").isLeft shouldBe true
    }
  }
}
