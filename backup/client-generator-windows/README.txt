CLIENT GENERATOR (Windows)
==========================

Is folder me Windows apps:

  algo-client-generator.exe   -> admin tool (aapke liye). Self-contained.
  algo-client.exe             -> wahi client app jo ZIP ke andar jata hai
                                 (reference/optional; generator me embed hai).

Generator me client app PEHLE SE embedded hai, isliye kisi bhi folder se
chalane par bhi generated ZIP me hamesha "algo-client.exe" (Windows app) hi
jayega. Dono files Windows par direct double-click se chalti hain.


ADMIN: CLIENT GENERATE KARNA
----------------------------
1. Algo server naya binary chala raha ho (jisme /api/clients/issue endpoint ho).
2. algo-client-generator.exe double-click karein. Browser page khulega.
3. Server URL daalein. Agar server par ALGO_ADMIN_KEY set hai to admin key bhi.
4. "Generate Client" dabayein.
5. Permanent client id banega aur ZIP download hoga:
   backup\client-apps\<client_id>.zip
6. Wahi ZIP user ko bhej dein. Har user ka client id permanent hota hai.


USER: ZIP SE CLIENT CHALANA (Windows)
-------------------------------------
1. ZIP extract karein.
2. algo-client.exe double-click karein.
   (Windows SmartScreen ho to: More info -> Run anyway.)
3. Page me "Generate Access Token" dabayein.
4. "Connect to Algo" dabayein -> algo app browser me khul jayega.
5. Client id kabhi nahi badalta; folder sambhal kar rakhein.


NOTE
----
- Server par naya binary zaroori hai (issue/register endpoints ke saath),
  warna "Generate Client" server refuse karega.
- Generator ka output alag folder me jata hai: backup\client-apps
