// Catalogue MongoDB : un document par produit, des attributs variables selon la catégorie (ADR-002).
// product_id est attribué par l'application (compteur atomique) : c'est le lien logique avec PostgreSQL.
const dbName = process.env.MONGO_INITDB_DATABASE || "market";
const d = db.getSiblingDB(dbName);

d.createUser({
  user: process.env.MONGO_CATALOG_USER,
  pwd: process.env.MONGO_CATALOG_PASSWORD,
  roles: [{ role: "readWrite", db: dbName }],   // moindre droit : le service ne voit que cette base
});

const now = new Date();
const P = (product_id, name, category, price_cents, description, attributes) => ({
  product_id, name, category, price_cents, currency: "EUR", description,
  status: "active", attributes, created_at: now, updated_at: now,
});

d.catalog.insertMany([
  P(1, "Casque audio Aria X", "Audio", 8999, "Casque Bluetooth à réduction de bruit active.", { autonomie_h: 40, bluetooth: "5.3", anc: true, couleur: "noir" }),
  P(2, "Sneakers Urban Run 42", "Chaussures", 7400, "Sneakers de running urbain, semelle amortissante.", { pointure: 42, matiere: "mesh recyclé", couleur: "blanc" }),
  P(3, "Chargeur rapide 65 W", "Accessoires", 2490, "Chargeur GaN USB-C double port.", { puissance_w: 65, ports: 2, gan: true }),
  P(4, "Écouteurs sport Loop", "Audio", 3990, "Écouteurs intra-auriculaires résistants à la sueur.", { autonomie_h: 8, ipx: "IPX5", couleur: "bleu" }),
  P(5, "Sac à dos Transit", "Bagagerie", 5900, "Sac à dos 24 L avec compartiment ordinateur 15 pouces.", { volume_l: 24, ordinateur_pouces: 15, impermeable: true }),
  P(6, "Montre connectée Pulse", "Wearable", 14900, "Montre GPS avec suivi cardiaque et sommeil.", { autonomie_j: 7, gps: true, etanche_m: 50 }),
  P(7, "Enceinte Nomad", "Audio", 6900, "Enceinte portable étanche.", { autonomie_h: 14, puissance_w: 20, ipx: "IPX7" }),
  P(8, "Sneakers Trail 43", "Chaussures", 8900, "Chaussures de trail à crampons.", { pointure: 43, matiere: "cuir synthétique", impermeable: true }),
  P(9, "Câble USB-C tressé 2 m", "Accessoires", 1290, "Câble nylon tressé charge rapide 100 W.", { longueur_m: 2, puissance_max_w: 100 }),
  P(10, "Valise cabine Voyage", "Bagagerie", 12900, "Valise rigide cabine 38 L.", { volume_l: 38, roues: 4, cadenas_tsa: true }),
  P(11, "Bracelet fitness Band", "Wearable", 4900, "Bracelet d'activité avec écran couleur.", { autonomie_j: 14, etanche_m: 50 }),
  P(12, "Batterie externe 20 000 mAh", "Accessoires", 3490, "Batterie externe USB-C 22,5 W.", { capacite_mah: 20000, puissance_w: 22.5 }),
]);

d.catalog.createIndex({ product_id: 1 }, { unique: true, name: "product_id_unique" });
d.catalog.createIndex({ name: "text", description: "text" }, { default_language: "french", name: "text_search" });
d.catalog.createIndex({ category: 1, status: 1 }, { name: "category_status" });
d.counters.insertOne({ _id: "product_id", seq: 12 });
