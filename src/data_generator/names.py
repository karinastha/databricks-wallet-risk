"""Reference lists for the synthetic Nepali population. All people are fictional."""

MALE_FIRST = [
    "Ram", "Hari", "Krishna", "Bikash", "Prakash", "Rajesh", "Suman", "Dipak", "Roshan", "Santosh",
    "Anil", "Sanjay", "Bishal", "Nabin", "Sunil", "Kiran", "Ramesh", "Gopal", "Binod", "Saroj",
]
FEMALE_FIRST = [
    "Sita", "Gita", "Sunita", "Sabina", "Kamala", "Nirmala", "Pooja", "Asmita", "Manisha", "Anita",
    "Sarita", "Rita", "Bimala", "Shanti", "Sushila", "Laxmi", "Srijana", "Anjali", "Rojina", "Sapana",
]
MALE_MIDDLE = ["Bahadur", "Prasad", "Kumar", "", "", ""]
FEMALE_MIDDLE = ["Kumari", "Maya", "Devi", "", "", ""]
SURNAMES = [
    "Thapa", "Shrestha", "Gurung", "Tamang", "Rai", "Magar", "Karki", "Adhikari", "Sharma", "Poudel",
    "Khadka", "Bhattarai", "Maharjan", "Lama", "KC", "Basnet", "Joshi", "Pandey", "Limbu", "Shahi",
    "Ghimire", "Dahal", "Bista", "Subedi",
]
# Common spelling variants seen across systems (transliteration from Devanagari).
TRANSLITERATION = {
    "Sita": "Seeta", "Gita": "Geeta", "Laxmi": "Lakshmi", "Pooja": "Puja", "Krishna": "Krisna",
    "Shrestha": "Shresta", "Adhikari": "Adhikary", "Poudel": "Paudel", "Bhattarai": "Bhattrai",
    "KC": "K.C.", "Sunita": "Suneeta", "Nirmala": "Nirmla",
}
CITIES = [
    ("Kathmandu", 27), ("Lalitpur", 25), ("Bhaktapur", 26), ("Pokhara", 40), ("Biratnagar", 6),
    ("Butwal", 47), ("Bharatpur", 35), ("Dharan", 10), ("Birgunj", 33), ("Nepalgunj", 57),
]
CITY_WEIGHTS = [30, 12, 6, 12, 8, 7, 8, 6, 6, 5]
EMAIL_DOMAINS = ["gmail.com", "yahoo.com", "outlook.com", "hotmail.com"]
PHONE_PREFIXES = ["984", "985", "986", "980", "981", "982", "974", "976"]
MERCHANT_TYPES = [
    ("Grocery", "5411", "LOW"), ("Restaurant", "5812", "LOW"), ("Pharmacy", "5912", "LOW"),
    ("Electronics", "5732", "MEDIUM"), ("Fuel", "5541", "LOW"), ("Telecom Recharge", "4814", "LOW"),
    ("Online Gaming", "7995", "HIGH"), ("Money Transfer Agent", "6051", "HIGH"),
    ("Clothing", "5651", "LOW"), ("Airline", "4511", "MEDIUM"),
]
MERCHANT_WORDS = ["Himalayan", "Everest", "Annapurna", "Bagmati", "Gandaki", "Koshi", "Sagarmatha",
                  "Lumbini", "Mustang", "Ilam", "Janakpur", "Phewa"]
