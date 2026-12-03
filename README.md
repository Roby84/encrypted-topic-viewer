# Encrypted Topic Viewer

IntelliJ plugin to read Kafka messages whose value is AES-GCM encrypted Avro.
Modified version of [Kafkalytic](https://github.com/ermadan/kafkalytic), see `NOTICE`.

## Value layout

`IV | ciphertext | GCM tag`, optionally Base64 encoded. No additional authenticated data.
An optional clear prefix of any length may precede it: set its length (0 if none) and whether
to keep it in front of the decrypted bytes or drop it.
In the consume dialog pick `DecryptingAvroDeserializer` and fill every field: there are no defaults.
The secret can be plain text, Base64 or hexadecimal digits; one longer than the key length is truncated.
The secret is never saved.

## Build

Requires Gradle 9 and a local IntelliJ IDEA 262 or later:

    gradle buildPlugin -PideaPath="/path/to/idea"
