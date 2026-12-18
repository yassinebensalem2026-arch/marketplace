#!/bin/sh
# Télécharge 12 photos libres (Unsplash License) dans ui/img/N.jpg. À lancer sur ta machine : ./scripts/fetch_images.sh
# Si un téléchargement échoue, la boutique garde l'icône N.svg.
set -u
cd "$(dirname "$0")/../ui/img" || exit 1
fetch() {  # numéro  id-photo-unsplash
  curl -fsSL --max-time 30 "https://unsplash.com/photos/$2/download?force=true&w=640" -o "$1.tmp" \
    && [ "$(head -c 2 "$1.tmp" | od -An -tx1 | tr -d ' \n')" = "ffd8" ] \
    && mv "$1.tmp" "$1.jpg" && echo "OK   $1.jpg" || { rm -f "$1.tmp"; echo "FAIL $1 (icône conservée)"; }
}
fetch 1 btxp7v1WNCo   # casque sans fil noir
fetch 2 ao3VF36gi1c   # sneakers blanches
fetch 3 PtpKoPFQs2A   # chargeur USB-C
fetch 4 YwJGDLKOE48   # écouteurs bluetooth
fetch 5 43xpOwurMEI   # sac à dos noir
fetch 6 QhF3YGsDrYk   # montre connectée
fetch 7 eeEsmrTVH7Q   # enceinte portable
fetch 8 C9tgMQtCtzE   # chaussures de randonnée
fetch 9 RWxeE7wu1T8   # câble USB-C
fetch 10 iGXIjzloB2k  # valise
fetch 11 bP8VG_dkmos  # bracelet fitness
fetch 12 Ofx43JYZgBo  # batterie externe
echo "Photos : Unsplash (https://unsplash.com/license), licence gratuite, usage commercial autorisé." > LICENSE-photos.txt
