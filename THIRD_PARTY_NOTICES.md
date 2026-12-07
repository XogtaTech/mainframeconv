# Third-party notices

mainframeconv's own decoding is clean-room: copybook parsing, EBCDIC and DBCS
code pages, and packed/zoned/binary/HFP/DECFLOAT numerics are implemented from
the COBOL and EBCDIC specifications, with no vendor source used or copied.
Everything below is a dependency, not a derivation.

## Direct dependencies

| Module | Version | Licence | Used for |
|---|---|---|---|
| `github.com/xogtatech/gomainframe` | v1.1.0 | Apache-2.0 | copybook parsing, EBCDIC decode, record framing |
| `github.com/apache/arrow-go/v18` | v18.0.0 | Apache-2.0 | Parquet writer |
| `github.com/linkedin/goavro/v2` | v2.15.0 | Apache-2.0 | Avro object-container writer |
| `github.com/aws/aws-sdk-go-v2` | v1.43.5 | Apache-2.0 | S3 sink |
| `github.com/aws/aws-sdk-go-v2/config` | v1.32.36 | Apache-2.0 | S3 sink |
| `github.com/aws/aws-sdk-go-v2/credentials` | v1.19.35 | Apache-2.0 | S3 sink |
| `github.com/aws/aws-sdk-go-v2/feature/s3/manager` | v1.22.42 | Apache-2.0 | S3 multipart upload |
| `github.com/aws/aws-sdk-go-v2/service/s3` | v1.107.1 | Apache-2.0 | S3 sink |
| `github.com/Azure/azure-sdk-for-go/sdk/azidentity` | v1.14.0 | MIT | ADLS authentication |
| `github.com/Azure/azure-sdk-for-go/sdk/storage/azblob` | v1.8.0 | MIT | ADLS sink |
| `github.com/colinmarc/hdfs/v2` | v2.4.0 | MIT | HDFS source and sink |
| `github.com/jcmturner/gokrb5/v8` | v8.4.4 | Apache-2.0 | Kerberos for HDFS |
| `github.com/golang/snappy` | v0.0.4 | BSD-3-Clause | Avro snappy codec (arrow-go also uses it for Parquet) |
| `github.com/klauspost/compress` | v1.20.2 | BSD-3-Clause; some files Apache-2.0 or MIT | Avro zstd codec (arrow-go also uses it for Parquet) |

Every one is a permissive licence — Apache-2.0, MIT or BSD-3-Clause. Nothing
in the direct set is copyleft, so a binary built from this tree can be
redistributed under Apache-2.0 provided these notices travel with it.

## Reference data

EBCDIC code-page mappings are derived from authoritative, permissively
licensed references: the `golang.org/x/text` charmaps, the Compart
character-set tables (https://www.compart.com/en/unicode/charsets), and ICU
`.ucm` mapping files under the Unicode licence. Character mappings are
factual data; no code was taken.

## What this file is not

A transitive audit. The cloud SDKs alone pull in dozens of modules, and while
the AWS and Azure trees are wholly Apache-2.0 and MIT respectively, that is a
claim about the versions pinned in `go.mod` today rather than a guarantee
about tomorrow's. `go mod graph` is the authority, and anyone redistributing
binaries should run it and keep the output with the release.
