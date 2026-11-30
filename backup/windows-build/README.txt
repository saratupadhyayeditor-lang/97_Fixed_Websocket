WINDOWS BUILD BACKUP
====================

Teeno apps Windows par direct double-click chalte hain (PE .exe):

  algo-server.exe             main algo app (server)
  algo-client-generator.exe   admin client generator (client andar embedded hai)
  algo-client.exe             user client app (jo generator ke ZIP me jata hai)

Build command (cross-compile):
  cargo build --release --target x86_64-pc-windows-gnu

SHA256 checksums: SHA256SUMS.txt

Chalane ka tarika:
- algo-server.exe          main app (data/config ke hisaab se chalta hai)
- algo-client-generator.exe page khulta hai -> "Generate Client" -> ZIP download
- algo-client.exe          page khulta hai -> "Generate Access Token" -> "Connect to Algo"

Note: generator me client app pehle se embedded hai, isliye kisi bhi folder se
chalane par bhi ZIP me hamesha "algo-client.exe" hi jayega.
