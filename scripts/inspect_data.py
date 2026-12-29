import pandas as pd

listings = pd.read_csv("data/raw/listings.csv.gz")
calendar = pd.read_csv("data/raw/calendar.csv.gz")
reviews = pd.read_csv("data/raw/reviews.csv.gz")
neighbourhoods = pd.read_csv("data/raw/neighbourhoods.csv")


# # Count rows and columns
# print("Listings:", listings.shape)
# print("Calendar:", calendar.shape)
# print("Reviews:", reviews.shape)
# print("Neighbourhoods:", neighbourhoods.shape)

# print("Listings columns:", listings.columns)
# print("Calendar columns:", calendar.columns)
# print("Reviews columns:", reviews.columns)
# print("Neighbourhoods columns:", neighbourhoods.columns)


# # Is listing_id unique?
# print(calendar["listing_id"].is_unique)

# # Is the combination unique?
# print(
#     calendar.duplicated(
#         subset=["listing_id", "date"]
#     ).sum()
# )

# # Does every calendar listing exist in listings?
# print(
#     calendar["listing_id"].isin(listings["id"]).all()
# )

print(listings.head())

# print(neighbourhoods.isna().sum())

# print(
#     listings["neighbourhood_cleansed"]
#     .isin(neighbourhoods["neighbourhood"])
#     .value_counts()
# )

print(listings['scrape_id'].nunique())