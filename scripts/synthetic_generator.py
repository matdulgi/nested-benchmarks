import json
import random
import os
import re
import multiprocessing
import uuid
import datetime
import pyarrow as pa
import pyarrow.parquet as pq

"""
configured by synthetic_config.json

---
### Employee 

#### depth1 (Nesting 0)
{
  "id": string, 
  "name": string, 
  "age": int, 
  "department": string,
  "address": string
}

#### depth2 (Nesting 1)
{
  ... (d1 fields),
  "projects": [  <-- 1. Array
    {
      "name": string,
      "budget": int
    }
  ]
}

#### depth3 (Nesting 2)
{
  ... (d1 fields),
  "projects": [  <-- 1. Array
    {
      "name": string, 
      "budget": int,
      "members": [  <-- 2. Array
        {
          "name": string,
          "role": string,
          "experience": int
        }
      ]
    }
  ]
}

#### depth4 (Nesting 3)
{
  ... (d1 fields),
  "projects": [  <-- 1. Array
    {
      "name": string, "budget": int,
      "members": [  <-- 2. Array
        {
          "name": string, 
          "role": string, 
          "experience": int,
          "tasks": [  <-- 3. Array
            {
              "title": string,
              "status": string,
              "due_date": string
            }
          ]
        }
      ]
    }
  ]
}
---
"""


""" 
comparison by wide / narrow

narrow: {
    "e_id": int,
    "e_name": string,
    "referer": [{
        "r_id": string,
        "r_name": string
    }]
}

outer wide: {
    "e_id": int, 
    "e_name": string, 
    "e_age": int, 
    "e_department": string,
    "e_email": string,
    "e_phone": string,
    "e_salary": float,
    "e_address": string,
    "referer": [{
        "r_id": string,
        "r_name": string
    }]
}

inner wide: {
    "e_id": string,
    "e_name": string,
    "referer": [{
        "r_id": string,
        "r_name": string,
        "r_age": int,
        "r_department": string,
        "r_email": string,
        "r_phone": string,
        "r_salary": float,
        "r_address": string
    }]
}

both wide: {
    "e_id": int,
    "e_name": string,
    "e_age": int,
    "e_department": string,
    "e_email": string,
    "e_phone": string,
    "e_salary": float,
    "e_address": string,
    "referer": [{
        "r_id": string,
        "r_name": string,
        "r_age": int,
        "r_department": string,
        "r_email": string,
        "r_phone": string,
        "r_salary": float,
        "r_address": string
    }]
}
"""



def remove_json_comments(json_str):
    """remove comments from JSON"""
    json_str = re.sub(r'//.*', '', json_str)
    json_str = re.sub(r'#.*', '', json_str)
    return json_str

config_file_path = "synthetic_config.json"
with open(config_file_path, "r", encoding="utf-8") as file:
    json_str = file.read()
    clean_json_str = remove_json_comments(json_str)
    data = json.loads(clean_json_str)

data_dir_root = data.get("dataDir", "data")

generator_config = data.get("dataGenerator", {})

counts = generator_config.get("numRowsList", [100, 1000, 10000])
depths = generator_config.get("depths", ["depth1", "depth2", "depth3", "depth4"])
widths = generator_config.get("widths", ["narrow", "outer_wide", "inner_wide", "both_wide"])
array_lengths = generator_config.get("arrayLengths", [1, 10, 100])
chunk_size = generator_config.get("chunkSize", 10000)
num_cores = generator_config.get("numCores", 1)

SEED = 42
random.seed(SEED)

NAMES = ["John Doe", "Jane Smith", "Alice Brown", "Bob Johnson", "Charlie Kim", "David Lee", "Emily Davis", "Frank Wilson", "Grace Martinez", "Henry White"]
CITIES = ["New York", "Los Angeles", "London", "Berlin", "Seoul", "Tokyo", "Paris", "Toronto", "Sydney", "San Francisco"]
COUNTRIES = ["USA", "UK", "Germany", "South Korea", "Japan", "France", "Canada", "Australia", "China", "Brazil"]
DEPARTMENTS = ["AI Research", "Cloud Computing", "Marketing", "Human Resources", "Finance", "Software Development", "Cybersecurity", "Data Analytics", "Customer Support", "Sales"]
PROJECT_NAMES = ["Project Phoenix", "Apollo Initiative", "Quantum Leap", "Blue Ocean", "Nova System", "Orion Protocol"]
ROLES = ["Project Manager", "Lead Developer", "UX/UI Designer", "QA Engineer", "Data Scientist", "Backend Developer"]
TASK_TITLES = ["Design API", "Implement Auth", "Write Unit Tests", "Deploy to Staging", "User Feedback Analysis", "DB Migration"]
TASK_STATUSES = ["Pending", "In Progress", "Completed", "Blocked"]
EMAILS = ["@example.com", "@gmail.com", "@company.com", "@tech.org"]


# --- Helper Function ---
def generate_random_date(start_year=2025, end_year=2026):
    start_date = datetime.date(start_year, 1, 1)
    end_date = datetime.date(end_year, 12, 31)
    time_between_dates = end_date - start_date
    random_number_of_days = random.randrange(time_between_dates.days)
    random_date = start_date + datetime.timedelta(days=random_number_of_days)
    return random_date.isoformat()

def generate_random_phone():
    return f"010-{random.randint(1000, 9999)}-{random.randint(1000, 9999)}"


def generate_employee_depth1(array_length):
    return {
        "e_id": str(uuid.uuid4()),
        "e_name": random.choice(NAMES),
        "e_age": random.randint(22, 60),
        "e_department": random.choice(DEPARTMENTS),
        "e_address": f"{random.choice(CITIES)}, {random.choice(COUNTRIES)}" 
    }

def generate_employee_depth2(array_length):
    employee = generate_employee_depth1(array_length)
    employee["e_projects"] = [
        {"p_name": random.choice(PROJECT_NAMES),
         "p_budget": random.randint(10000, 500000)}
        for _ in range(array_length)
    ]
    return employee

def generate_employee_depth3(array_length):
    employee = generate_employee_depth2(array_length)
    for project in employee["e_projects"]:
        project["p_members"] = [{
            "m_name": random.choice(NAMES),
            "m_role": random.choice(ROLES),
            "m_experience": random.randint(0, 10)
        } for _ in range(array_length)]
    return employee

def generate_employee_depth4(array_length):
    # (same as depth3)
    employee = generate_employee_depth3(array_length)
    for project in employee["e_projects"]:
        for member in project["p_members"]:
            member["m_tasks"] = [{
                "t_title": random.choice(TASK_TITLES),
                "t_status": random.choice(TASK_STATUSES),
                "t_due_date": generate_random_date()
            } for _ in range(array_length)]
    return employee

def _generate_common_wide_fields(prefix: str):
    name = random.choice(NAMES)
    return {
        f"{prefix}age": random.randint(22, 60),
        f"{prefix}department": random.choice(DEPARTMENTS),
        f"{prefix}email": f"{name.lower().replace(' ', '.')}{random.choice(EMAILS)}",
        f"{prefix}phone": generate_random_phone(),
        f"{prefix}salary": round(random.uniform(50000.0, 150000.0), 2),
        f"{prefix}address": f"{random.choice(CITIES)}, {random.choice(COUNTRIES)}"
    }

def _generate_referer_narrow():
    return {
        "r_id": str(uuid.uuid4()),
        "r_name": random.choice(NAMES)
    }

def _generate_referer_wide():
    referer_data = _generate_referer_narrow()
    referer_data.update(_generate_common_wide_fields(prefix="r_"))
    return referer_data

def generate_employee_narrow(array_length):
    return {
        "e_id": str(uuid.uuid4()),
        "e_name": random.choice(NAMES),
        "referer": [_generate_referer_narrow() for _ in range(array_length)]
    }

def generate_employee_outer_wide(array_length):
    data = {
        "e_id": str(uuid.uuid4()),
        "e_name": random.choice(NAMES),
    }
    data.update(_generate_common_wide_fields(prefix="e_"))
    data["referer"] = [_generate_referer_narrow() for _ in range(array_length)]
    return data

def generate_employee_inner_wide(array_length):
    return {
        "e_id": str(uuid.uuid4()),
        "e_name": random.choice(NAMES),
        "referer": [_generate_referer_wide() for _ in range(array_length)]
    }

def generate_employee_both_wide(array_length):
    data = {
        "e_id": str(uuid.uuid4()),
        "e_name": random.choice(NAMES),
    }
    data.update(_generate_common_wide_fields(prefix="e_"))
    data["referer"] = [_generate_referer_wide() for _ in range(array_length)]
    return data

ALL_FUNCTIONS = {
    # Depth scenario
    "depth1": generate_employee_depth1,
    "depth2": generate_employee_depth2,
    "depth3": generate_employee_depth3,
    "depth4": generate_employee_depth4,
    # Width scenario
    "narrow": generate_employee_narrow,
    "outer_wide": generate_employee_outer_wide,
    "inner_wide": generate_employee_inner_wide,
    "both_wide": generate_employee_both_wide,
}


def generate_parquet_chunk(args):
    """
    one file per chunk
    """
    generator_key, array_length, part_file_path, num_rows_to_generate = args

    func = ALL_FUNCTIONS.get(generator_key)
    if not func:
        return f"[PARQUET ERROR] Unknown generator key: {generator_key}"

    try:
        data = [func(array_length) for _ in range(num_rows_to_generate)]

        if not data:
            return f"[PARQUET SKIP] {part_file_path} (0 rows)"

        table = pa.Table.from_pylist(data)
        pq.write_table(table, part_file_path, compression='snappy')

        return f"[PARQUET WRITE] {part_file_path} ({num_rows_to_generate} rows)"

    except Exception as e:
        return f"[PARQUET ERROR] {part_file_path} - {e}"


def create_jobs_for_scenario(scenario_keys, num_rows_list, array_lengths, chunk_size, dataset_name):
    jobs = []

    active_keys = [k for k in scenario_keys if k in ALL_FUNCTIONS]
    if active_keys:
        print(f"Target {dataset_name} keys to generate: {active_keys}")

    for key in active_keys:
        for num_rows in num_rows_list:
            for array_length in array_lengths:

                dataset_dir = f"{data_dir_root}/{dataset_name}/{key.replace('_', '')}_{num_rows}_{array_length}"
                os.makedirs(dataset_dir, exist_ok=True)

                num_chunks = (num_rows + chunk_size - 1) // chunk_size
                if num_chunks == 0 and num_rows > 0:
                    num_chunks = 1

                if num_chunks == 1:
                    part_file_path = f"{dataset_dir}/part-00000.parquet"
                    jobs.append((key, array_length, part_file_path, num_rows))

                else:
                    for i in range(num_chunks):
                        actual_rows_in_chunk = min(chunk_size, num_rows - i * chunk_size)
                        if actual_rows_in_chunk <= 0:
                            continue
                        part_file_path = f"{dataset_dir}/part-{i:05d}.parquet"
                        jobs.append((key, array_length, part_file_path, actual_rows_in_chunk))
    return jobs

if __name__ == "__main__":

    all_jobs = []
    os.makedirs(data_dir_root, exist_ok=True)

    depth_jobs = create_jobs_for_scenario(depths, counts, array_lengths, chunk_size, "employee_depth")
    all_jobs.extend(depth_jobs)

    width_jobs = create_jobs_for_scenario(widths, counts, array_lengths, chunk_size, "employee_width")
    all_jobs.extend(width_jobs)

    if not all_jobs:
        print("No jobs to run. Check 'depths' or 'widths' in synthetic_config.json.")
        exit()

    print(f"\nStarting {len(all_jobs)} total generation tasks using {num_cores} processes...")

    with multiprocessing.Pool(processes=num_cores) as pool:
        results = list(pool.imap_unordered(generate_parquet_chunk, all_jobs))
        for r in results:
            print(r)

    print("\n All Parquet datasets generated successfully.")