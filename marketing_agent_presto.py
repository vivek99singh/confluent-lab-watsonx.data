"""
River Hotels AI Marketing Agent - watsonx.data Presto + Gemini
Queries Iceberg tables via watsonx.data Presto engine.

NOTE: Update PRESTO_USER and PRESTO_PASS with your watsonx.data credentials.
Authentication format: ibmlhapikey_<service_id> / IAM token
"""
import requests
import json
import pandas as pd
import prestodb

# === Configuration ===
import os

# === Configuration (set via environment variables) ===
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")
GEMINI_URL = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-flash-latest:generateContent?key={GEMINI_API_KEY}"

# watsonx.data Presto connection
PRESTO_HOST = os.environ.get("PRESTO_HOST", "")
PRESTO_PORT = int(os.environ.get("PRESTO_PORT", "443"))
PRESTO_USER = os.environ.get("PRESTO_USER", "")
PRESTO_PASS = os.environ.get("PRESTO_PASS", "")
CATALOG = os.environ.get("PRESTO_CATALOG", "confluent_tableflow_new")
SCHEMA = os.environ.get("PRESTO_SCHEMA", "v1")

# Table GUIDs (from Tableflow S3 structure)
TABLE_MAP = {
    "denormalized_hotel_bookings": '"d011c07e-320d-47ec-bcc4-3573747216a4"',
    "clickstream": '"c0ebe54f-4d6d-47b7-8237-8db80d626231"',
    "reviews_with_sentiment": '"d8114333-d4c4-40ee-91d0-91b89712d730"',
}


def get_presto_connection():
    """Connect to watsonx.data Presto engine."""
    return prestodb.dbapi.connect(
        host=PRESTO_HOST,
        port=PRESTO_PORT,
        user=PRESTO_USER,
        catalog=CATALOG,
        schema=SCHEMA,
        http_scheme="https",
        auth=prestodb.auth.BasicAuthentication(PRESTO_USER, PRESTO_PASS),
    )


def query_table(table_name):
    """Query table from watsonx.data Presto, return as DataFrame."""
    actual_table = TABLE_MAP.get(table_name, f'"{table_name}"')
    sql = f"SELECT * FROM {CATALOG}.{SCHEMA}.{actual_table}"
    conn = get_presto_connection()
    cursor = conn.cursor()
    cursor.execute(sql)
    columns = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()
    cursor.close()
    conn.close()
    return pd.DataFrame(rows, columns=columns)


def call_gemini(prompt):
    """Call Google Gemini API."""
    resp = requests.post(GEMINI_URL, json={
        "contents": [{"parts": [{"text": prompt}]}]
    }, headers={"Content-Type": "application/json"})
    data = resp.json()
    if "candidates" not in data:
        print(f"   ⚠️  Gemini error: {data.get('error', {}).get('message', data)}")
        return "AI generation failed."
    return data["candidates"][0]["content"]["parts"][0]["text"]


def get_hotel_to_promote(hotel_category):
    bookings_df = query_table("denormalized_hotel_bookings")
    reviews_df = query_table("reviews_with_sentiment")
    bm = bookings_df.groupby("hotel_id").agg(
        hotel_name=("hotel_name", "first"), hotel_city=("hotel_city", "first"),
        hotel_country=("hotel_country", "first"), hotel_category=("hotel_category", "first"),
        hotel_description=("hotel_description", "first"), total_bookings_count=("booking_id", "count"),
    ).reset_index()
    rm = reviews_df.groupby("hotel_id").agg(
        average_review_rating=("review_rating", "mean"), review_count=("review_id", "count"),
    ).reset_index()
    perf = bm.merge(rm, on="hotel_id", how="left")
    avg_rating = perf["average_review_rating"].mean()
    candidates = perf[
        (perf["hotel_category"] == hotel_category) & (perf["review_count"] > 2) & (perf["average_review_rating"] > avg_rating)
    ].sort_values("total_bookings_count")
    return candidates.iloc[0].to_dict() if not candidates.empty else None


def summarize_customer_reviews(hotel_id):
    reviews_df = query_table("reviews_with_sentiment")
    hotel_reviews = reviews_df[(reviews_df["hotel_id"] == hotel_id) & (reviews_df["review_rating"] >= 3)]
    if hotel_reviews.empty:
        return "No positive reviews found."
    reviews_text = "\n".join([f"- (Rating {r['review_rating']}/5) {r['review_text']}" for _, r in hotel_reviews.head(20).iterrows()])
    return call_gemini(f"Analyze these hotel reviews and extract the top 3 reasons guests love this hotel. Be concise.\n\nReviews:\n{reviews_text}\n\nTop 3 reasons:")


def generate_social_post(hotel, summary):
    return call_gemini(f"Create a short social media post (max 280 chars) with emojis promoting {hotel['hotel_name']} in {hotel['hotel_city']}, {hotel['hotel_country']}. Why guests love it: {summary}")


def identify_target_customers(hotel_category):
    clickstream_df = query_table("clickstream")
    bookings_df = query_table("denormalized_hotel_bookings")
    category_customers = bookings_df[bookings_df["hotel_category"] == hotel_category]["customer_email"].unique()
    cs = clickstream_df[
        (clickstream_df["customer_email"].isin(category_customers)) &
        (clickstream_df["action"].isin(["page-view", "page-click", "booking-click"]))
    ]
    agg = cs.groupby("customer_email").agg(
        page_views=("action", lambda x: (x == "page-view").sum()),
        page_clicks=("action", lambda x: (x == "page-click").sum()),
        bookings=("action", lambda x: (x == "booking-click").sum()),
    ).reset_index().sort_values(["bookings", "page_views"], ascending=[True, False]).head(10)
    return agg.to_dict("records")


def analyze_sentiment(hotel_id):
    reviews_df = query_table("reviews_with_sentiment")
    hotel_reviews = reviews_df[reviews_df["hotel_id"] == hotel_id].head(15)
    if hotel_reviews.empty:
        return "No reviews found."
    reviews_text = "\n".join([f"- {r['review_text']}" for _, r in hotel_reviews.iterrows()])
    return call_gemini(f"Analyze these hotel reviews for sentiment on cleanliness, amenities, and service. Format: Aspect: [Positive/Negative/Neutral] - summary\n\nReviews:\n{reviews_text}")


def run_marketing_agent(hotel_category="Resort"):
    print("=" * 70)
    print("🏨 RIVER HOTELS AI MARKETING AGENT (watsonx.data Presto + Gemini)")
    print("=" * 70)
    print(f"\n📋 Category: {hotel_category}\n" + "-" * 70)

    print("\n🔍 Step 1: Finding hotel to promote...")
    hotel = get_hotel_to_promote(hotel_category)
    if not hotel:
        print("❌ No suitable hotel found."); return
    print(f"   ✅ {hotel['hotel_name']} | {hotel['hotel_city']}, {hotel['hotel_country']}")
    print(f"   ⭐ {hotel['average_review_rating']:.1f} ({hotel['review_count']:.0f} reviews) | 📊 {hotel['total_bookings_count']} bookings")

    print("\n🎭 Step 2: Sentiment analysis...")
    print(f"   {analyze_sentiment(hotel['hotel_id'])}")

    print("\n📝 Step 3: Review summary...")
    summary = summarize_customer_reviews(hotel['hotel_id'])
    print(f"   {summary}")

    print("\n📱 Step 4: Social media post...")
    print(f"   {generate_social_post(hotel, summary)}")

    print("\n👥 Step 5: Target customers...")
    customers = identify_target_customers(hotel_category)
    print(f"   Found {len(customers)} targets:")
    for c in customers[:5]:
        print(f"   - {c['customer_email']} (views:{c['page_views']}, clicks:{c['page_clicks']}, bookings:{c['bookings']})")

    print("\n" + "=" * 70)
    print("✅ MARKETING CAMPAIGN READY!")
    print("=" * 70)


if __name__ == "__main__":
    import sys
    run_marketing_agent(sys.argv[1] if len(sys.argv) > 1 else "Resort")
