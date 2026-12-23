# B4 : conditions d'utilisation et WebSocket de mempool.space

Consulté le 2026-12-23. Sources : https://mempool.space/terms-of-service, https://mempool.space/docs/api/websocket, https://api.mempool.space/docs/api

## Conditions d'utilisation
- La page est datée du 10 juillet 2024. Le site et ses API sont exploités par Mempool Space K.K. (Japon) ; utiliser le site vaut acceptation des conditions.
- Les extraits que nous avons lus ne contiennent pas de règle précise sur l'usage de l'API : [à compléter après lecture intégrale de la page].

## Limites de débit
- REST : la documentation officielle indique que des limites sont appliquées et que leur dépassement renvoie une erreur HTTP 429. Les valeurs ne figurent pas dans les pages lues.
- WebSocket : la documentation indique aussi que des limites d'usage s'appliquent. Un abonnement payant (« enterprise sponsorship ») est proposé pour des limites plus hautes.
- Nos mesures (docs/resultats_J1_tx_*.json) : aucun 429 jusqu'à environ 0,94 requête/s sur des rafales de 20 appels de détail. Cela ne prouve pas l'absence de limite.

## WebSocket
- Adresse : wss://mempool.space/api/v1/ws
- `{"track-mempool-txids": true}` : reçoit les identifiants des transactions entrant dans le mempool (champs `added`, `removed`, `mined`, `replaced`), sans leur contenu.
- `{"track-mempool": true}` : même principe avec les transactions complètes ; la documentation le déconseille car le volume est important.
- Notre test de J1 n'écoutait que le flux par défaut, d'où un seul message de type `blocks`.

## Conséquences pour le projet
- Le sondage REST de `/mempool/recent` sature (10 transactions par appel). `track-mempool-txids` donnerait en principe tous les identifiants, mais le détail d'une transaction reste un appel REST d'environ 1 s : on enrichit un sous-ensemble.
- Décision pour J3 : le producteur direct garde le sondage REST (déjà testé). Le WebSocket est une piste pour J4 à J6, à tester avant de s'y engager.
- Conformité : les adresses sont des pseudonymes, jamais stockées en clair ni versionnées. mempool.space voit l'IP du client et les identifiants demandés.
