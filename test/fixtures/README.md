# Content-policy PDF fixtures

Generated with [pikepdf](https://pikepdf.readthedocs.io/) (qpdf) so the
encryption and object-stream layout come from an independent implementation.
Each file is a one-page PDF saved with `object_stream_mode=generate`, so its
dictionaries, including any `/JS` action, exist only inside an encrypted,
Flate-compressed object stream.

| File                                 | Encryption                           | Content    |
| ------------------------------------ | ------------------------------------ | ---------- |
| `encrypted-rc4-40-*`                 | R2, RC4 40-bit, empty user password  |            |
| `encrypted-rc4-128-*`                | R3, RC4 128-bit, empty user password |            |
| `encrypted-aes-128-*`                | R4, AESV2, empty user password       |            |
| `encrypted-aes-256-*`                | R6, AESV3, empty user password       |            |
| `encrypted-user-password-javascript` | R6, AESV3, user password required    | JavaScript |

`*-clean` files have no active content; `*-javascript` files have an
`/OpenAction` JavaScript action that runs `app.alert('fixture')`.
