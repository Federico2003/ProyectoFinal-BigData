// Runs once, on the first start of the mongo container (empty volume).
// Creates the application user, the three collections with $jsonSchema validators, and indexes.
const dbName = process.env.MONGO_APP_DB;
const appDb = db.getSiblingDB(dbName);

appDb.createUser({                       // least-privilege user used by Spark
  user: process.env.MONGO_APP_USER,
  pwd: process.env.MONGO_APP_PASSWORD,
  roles: [{ role: "readWrite", db: dbName }],
});

const num = ["double", "int", "long", "decimal"];
const int = ["int", "long"];

appDb.createCollection("transactions_enriched", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["_id", "transaction_id", "event_ts", "customer_id", "product_id", "quantity",
                 "unit_price", "net_amount", "category", "status", "batch_id", "ingested_at"],
      properties: {
        _id:              { bsonType: "string", description: "= transaction_id (upsert key)" },
        transaction_id:   { bsonType: "string" },
        event_ts:         { bsonType: "date" },
        customer_id:      { bsonType: int },
        product_id:       { bsonType: int },
        quantity:         { bsonType: int, minimum: 1 },
        unit_price:       { bsonType: num, minimum: 0 },
        discount_pct:     { bsonType: num, minimum: 0, maximum: 1 },
        gross_amount:     { bsonType: num },
        net_amount:       { bsonType: num },
        profit:           { bsonType: num },
        category:         { enum: ["electronics", "home", "fashion", "beauty", "sports", "books", "toys", "grocery"] },
        channel:          { bsonType: "string" },
        status:           { bsonType: "string" },
        loyalty_tier:     { enum: ["bronze", "silver", "gold", "platinum"] },
        age_group:        { bsonType: "string" },
        is_international: { bsonType: "bool" },
        batch_id:         { bsonType: int },
        ingested_at:      { bsonType: "date" },
      },
    },
  },
  validationLevel: "strict",
  validationAction: "error",
});

appDb.createCollection("category_sales_by_minute", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["_id", "window_start", "window_end", "category", "orders", "revenue", "updated_at"],
      properties: {
        _id:              { bsonType: "string", description: "<window_start>|<category>" },
        window_start:     { bsonType: "date" },
        window_end:       { bsonType: "date" },
        category:         { bsonType: "string" },
        orders:           { bsonType: int, minimum: 0 },
        units:            { bsonType: int },
        revenue:          { bsonType: num },
        profit:           { bsonType: num },
        avg_ticket:       { bsonType: num },
        unique_customers: { bsonType: int },
        updated_at:       { bsonType: "date" },
      },
    },
  },
  validationAction: "error",
});

appDb.createCollection("transactions_rejected");

appDb.transactions_enriched.createIndex({ event_ts: -1 });
appDb.transactions_enriched.createIndex({ category: 1, event_ts: -1 });
appDb.transactions_enriched.createIndex({ customer_id: 1, event_ts: -1 });
appDb.category_sales_by_minute.createIndex({ window_start: -1 });
appDb.transactions_rejected.createIndex({ reject_reason: 1 });
