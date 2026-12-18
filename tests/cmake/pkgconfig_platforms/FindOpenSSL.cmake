# Stands in for CMake's FindOpenSSL in the pkgconfig_platforms models: reports
# the libraries the calling model names (MODEL_OPENSSL_SSL and
# MODEL_OPENSSL_CRYPTO) and searches nothing.
set(OPENSSL_FOUND TRUE)
set(OpenSSL_FOUND TRUE)
set(OPENSSL_SSL_LIBRARY "${MODEL_OPENSSL_SSL}")
set(OPENSSL_CRYPTO_LIBRARY "${MODEL_OPENSSL_CRYPTO}")
