# build-certs

Optional input of the image build. Behind a TLS-intercepting proxy, `pip` inside `docker build` fails certificate
verification: place the proxy's CA bundle here as `ca-bundle.crt` and `pip` trusts it (`PIP_CERT`, reset after the
install steps; the file itself stays in the image, at `/opt/build-certs`). Without the file, the build falls back to the system trust store.

`*.crt` files are local to each machine and git-ignored.
