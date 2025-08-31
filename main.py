import asyncio
import datetime

import aiohttp
from more_itertools import chunked

from models import DbSession, SwapiPeople, close_orm, init_orm

MAX_REQUESTS = 5


async def get_people(person_id, session):
    try:
        async with session.get(f"https://www.swapi.tech/api/people/{person_id}/") as response:
            if response.status != 200:
                print(f"Ошибка {response.status} для персонажа {person_id}")
                return None

            json_data = await response.json()

            if "result" not in json_data or "properties" not in json_data["result"]:
                print(f"Некорректный формат данных для персонажа {person_id}")
                return None

            properties = json_data["result"]["properties"]

            defaults = {
                "birth_year":"unknown",
                "eye_color":"unknown",
                "hair_color":"unknown",
                "homeworld":"unknown",
                "mass":"unknown",
                "gender":"unknown",
                "name":"unknown",
                "skin_color":"unknown"
            }

            return {
                "birth_year":properties.get("birth_year") or defaults["birth_year"],
                "eye_color":properties.get("eye_color") or defaults["eye_color"],
                "hair_color":properties.get("hair_color") or defaults["hair_color"],
                "homeworld":properties.get("homeworld") or defaults["homeworld"],
                "mass":properties.get("mass") or defaults["mass"],
                "gender":properties.get("gender") or defaults["gender"],
                "name":properties.get("name") or defaults["name"],
                "skin_color":properties.get("skin_color") or defaults["skin_color"],
            }

    except Exception as e:
        print(f"Ошибка при получении персонажа {person_id}: {e}")
        return None


async def insert_results(people_list: list[dict]):
    valid_people = [p for p in people_list if p is not None]

    if not valid_people:
        return

    try:
        async with DbSession() as session:
            orm_objects = [
                SwapiPeople(
                    birthYear = people.get("birth_year"),
                    eyeColor = people.get("eye_color"),
                    hairColor = people.get("hair_color"),
                    homeworld = people.get("homeworld"),
                    mass = people.get("mass"),
                    gender = people.get("gender"),
                    name = people.get("name"),
                    skinColor = people.get("skin_color")
                )
                for people in valid_people
            ]
            session.add_all(orm_objects)
            await session.commit()
    except Exception as e:
        print(f"Ошибка при вставке данных: {e}")


async def main():
    await init_orm()
    async with aiohttp.ClientSession() as http_session:
        for chunk in chunked(range(1, 83), MAX_REQUESTS):
            coros = [get_people(person_id, http_session) for person_id in chunk]
            results = await asyncio.gather(*coros)
            asyncio.create_task(insert_results(results))
    tasks = asyncio.all_tasks()
    current_task = asyncio.current_task()
    tasks.remove(current_task)
    for task in tasks:
        await task
    await close_orm()


start = datetime.datetime.now()
main_coro = main()
asyncio.run(main_coro)
print(datetime.datetime.now() - start)