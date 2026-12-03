package com.example.common

import java.io.File

data class CertPair(val certFile: File, val keyFile: File)

object CertUtil {
    fun ensureSelfSignedCert(tag: String): CertPair {
        val dir = File("/tmp/bench_certs")
        dir.mkdirs()
        val certFile = File(dir, "$tag-cert.pem")
        val keyFile = File(dir, "$tag-key.pem")
        if (certFile.exists() && keyFile.exists() && certFile.length() > 0 && keyFile.length() > 0) {
            return CertPair(certFile, keyFile)
        }
        val proc = ProcessBuilder(
            "openssl", "req", "-x509", "-newkey", "ec",
            "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-keyout", keyFile.absolutePath,
            "-out", certFile.absolutePath,
            "-days", "365", "-nodes",
            "-subj", "/CN=localhost",
            "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1"
        ).redirectErrorStream(true).start()
        val out = proc.inputStream.bufferedReader().readText()
        val rc = proc.waitFor()
        require(rc == 0) { "openssl failed ($rc): $out" }
        return CertPair(certFile, keyFile)
    }
}
