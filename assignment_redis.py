import csv
from traceback import print_stack
import redis
from redis.commands.search.field import TextField, NumericField, TagField
from redis.commands.search.index_definition import IndexDefinition, IndexType
from redis.commands.search.query import Query


class RedisManager:
    def __init__(self):
        self.client = None

    # Function to connect to Redis Online Instance
    def connect(self):        
        try:
            self.client = redis.Redis( port=15251, db=0, username="default",
                host="redis-15251.crce217.ap-south-1-1.ec2.redns.redis-cloud.com",
                password="NSTCJIRZtWWfkzC8yCLPMaxrQJREMatx",
                decode_responses=True,
                socket_connect_timeout=5,
            ) 
            self.client.ping()
            print(F"CONNECTED TO REDIS DB INSTANCE SUCCESSFULLY\n")
        except Exception as err:
            print(f"Connection to the Redis Db failed with the error: {err}")
            print_stack()       


    # Function to load users into Redis Database
    # Data Structure Used: Redis Hash, Key pattern → user:<id>
    # Example: HSET user:101 name "Alice" email "alice@gmail.com" country "India"
    def load_users(self, filepath="datasets/users.txt"):        
        try:
            with open(filepath, "r", encoding="utf-8") as file:
                first_line = file.readline().strip()
                file.seek(0)
                # Detecting Redis Protocol Format
                if first_line.startswith('"user:'):
                    print("We have detected the Redis Protocol Format in users.txt")
                    records_imported = 0
                    batch = self.client.pipeline()
                    for line in file:
                        parts = line.strip().split('" "')
                        if len(parts) < 3:
                            continue
                        parts = [p.strip('"') for p in parts]
                        record_key = parts[0]
                        record_data = {}
                        for i in range(1, len(parts) - 1, 2):
                            field, value = parts[i], parts[i + 1]
                            record_data[field] = value
                        batch.hset(record_key, mapping=record_data)
                        records_imported += 1
                    batch.execute()
                    print(f"\nLoaded {records_imported} users from users.txt in Redis Format")
                    return records_imported
                # Detecting CSV Format
                else:
                    print("We have detected the CSV Format in users.txt")
                    csv_reader = csv.DictReader(file)
                    batch = self.client.pipeline()
                    count = 0
                    for row in csv_reader:
                        user_id = row.get("id")
                        if not user_id:
                            continue
                        key = f"user:{user_id}"
                        batch.hset(key, mapping=row)
                        count += 1
                    batch.execute()
                    print(f"\nLoaded {count} users from users.txt in CSV Format")
                    return count

        except FileNotFoundError:
            print(f"File not found at location: {filepath}")
            return 0
        except Exception as err:
            print(f"Failed to load users with error: {err}")
            print_stack()
            return 0              

    
    # Function to load userscores into Redis Database
    # Data Structure Used: Sorted Set (ZADD)
    # Key pattern → leaderboard:<id>
    # Example: ZADD leaderboard:1 500 "user:101", ZADD leaderboard:1 800 "user:102"
    def load_scores(self, filepath="datasets/userscores.csv"):        
        try:
            with open(filepath, "r", encoding="utf-8") as file:
                csv_reader = csv.DictReader(file)
                pipeline = self.client.pipeline()
                count = 0

                for row in csv_reader:
                    leaderboard_id = row.get("leaderboard")
                    score = float(row.get("score", 0))
                    user_id = row.get("user:id") or row.get("user_id")

                    if leaderboard_id and user_id:
                        leaderboard_key = f"leaderboard:{leaderboard_id}"
                        pipeline.zadd(leaderboard_key, {user_id: score})
                        count += 1

                pipeline.execute()
                print(f"Loaded {count} scores from userscores.csv into Redis in Sorted Set format")
                return count

        except FileNotFoundError:
            print(f"File not found at location: {filepath}")
            return 0
        except Exception as err:
            print(f"Failed to load scores with error: {err}")
            print_stack()
            return 0

    # Function query1() that returns all the attributes of the user by usr
    def query1(self, user_id):
        print(f"\nQuery1: Displaying the Attributes of Profile with UserId {user_id}\n")            
        try:
            key = f"user:{user_id}"
            profile = self.client.hgetall(key)
            if profile:                
                for field, value in profile.items():
                    print(f"{field:15}: {value}")
            else:
                print(f"No profile found for user passed {user_id}")
            return profile
        except Exception as err:
            print(f"Profile lookup failed with error: {err}")
            print_stack()
            return None

    # Function query2() that returns the coordinate (longitude and latitude) of the user
    def query2(self, user_id):
        print("\nQuery2: Displaying the Coordinates of User")  
        try:
            key = f"user:{user_id}"
            coords = self.client.hmget(key, ["longitude", "latitude"])
            if all(coords):
                print(f"\nLongitude: {coords[0]}, Latitude: {coords[1]}")
                return {"longitude": coords[0], "latitude": coords[1]}
            else:
                print(f"No location data for user {user_id}")
                return None
        except Exception as err:
            print(f"Location lookup failed with error: {err}")
            print_stack()
            return None

    # Function query3()
    def query3(self):
        print("\nQuery3: Displaying Even ID Users")       
        try:
            cursor = 0
            matching = []
            while True:
                cursor, keys = self.client.scan(cursor=cursor, match="user:*", count=20)
                for key in keys:
                    user_id = key.split(":")[1]
                    if user_id and user_id[0].isdigit() and int(user_id[0]) % 2 == 0:
                        last_name = self.client.hget(key, "last_name")
                        if last_name:
                            matching.append((key, last_name))
                if cursor == 0:
                    break
            print(f"Found {len(matching)} users with even IDs")
            for i, (key, name) in enumerate(matching[:10], 1):
                print(f"{i}. {key:20} | Last Name: {name}")
            return matching
        except Exception as err:
            print(f"Search failed with error: {err}")
            print_stack()
            return []

    # Function query4() that returns the female in China or Russia with a latitude between 40 and 46.
    def query4(self):        
        print("\nQuery4: Chinese or Russian Female with latitude between 40 & 46") 
        try:
            index_name = "idx:users"
            try:
                schema = [
                    TextField("first_name"),
                    TextField("gender"),
                    TagField("country"),
                    NumericField("latitude"),
                ]
                self.client.ft(index_name).create_index(
                    schema, definition=IndexDefinition(prefix=["user:"])
                )
                print("✓ Search index created")
            except Exception as err:
                if "Index already exists" in str(err):
                    print("✓ Using existing index")
                else:
                    raise err

            query_str = "@gender:female @country:{China|Russia} @latitude:[40 46]"
            query = Query(query_str).return_fields(
                "id", "first_name", "last_name", "country", "latitude"
            )
            results = self.client.ft(index_name).search(query)
            print(f"Found {results.total} matches:")
            for i, doc in enumerate(results.docs, 1):
                print(
                    f"{i}. {doc.id:10} | {doc.first_name} {doc.last_name:15} | "
                    f"{doc.country:10} | Lat: {doc.latitude}"
                )
            return results
        except Exception as err:
            print(f"Search failed with error: {err}")
            print_stack()
            return []

    # Function query5() that returns email ids of top 10 players
    def query5(self):
        print("\nQuery5: Email Ids of top 10 Players")         
        try:
            leaderboard_key = "leaderboard:2"
            top_players = self.client.zrevrange(
                leaderboard_key, 0, 9, withscores=True
            )
            print(f"{'Rank':<6} {'ID':<8} {'Score':<10} {'Email'}")
            print("-" * 50)
            for rank, (player_id, score) in enumerate(top_players, 1):
                email = self.client.hget(f"user:{player_id}", "email")
                print(f"{rank:<6} {player_id:<8} {score:<10.2f} {email or '[No email]'}")
            return top_players
        except Exception as err:
            print(f"Leaderboard lookup failed with error: {err}")
            print_stack()
            return []


# Main Function
def main():
    db = RedisManager()
    db.connect()
    db.load_users("datasets/users.txt")
    db.load_scores("datasets/userscores.csv")
    db.query1(299)
    db.query2(2836)
    db.query3()
    db.query4()
    db.query5()


if __name__ == "__main__":
    main()
