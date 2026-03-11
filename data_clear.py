import pandas as pd 
import requests 
from soda.scan import Scan 


url = "https://data.cityofchicago.org/resource/ijzp-q8t2.json?$limit=200"
full_url =  "https://data.cityofchicago.org/resource/ijzp-q8t2.json?$limit=20000"

response = requests.get(url)

data = pd.DataFrame(response.json())

# columns list
# ['id', 'case_number', 'date', 'block', 'iucr', 'primary_type', 'description', 'location_description', 'arrest', 'domestic', 'beat', 'district', 'ward', 'community_area', 'fbi_code', 'x_coordinate', 'y_coordinate', 'year', 'updated_on', 'latitude', 'longitude', 'location', ':@computed_region_awaf_s7ux', ':@computed_region_6mkv_f3dw', ':@computed_region_vrxf_vc4k', ':@computed_region_bdys_3d7i', ':@computed_region_43wa_7qmu', ':@computed_region_rpca_8um6', ':@computed_region_d9mm_jgwp', ':@computed_region_d3ds_rm58', ':@computed_region_8hcu_yrd4']

scan = Scan() 

scan.add_pandas_dataframe(
    dataset_name="crimes",
    pandas_df=data
)

CHICAGO_TOKEN = 'hedzZrKfqmoBSwW0qarNk8vOShM'
CHICAGO_SECRET_TOKEN = 'duQ5AIJjHAgYfZwgj1wl5k8Of_FbCWdwuU'
checks = """
checks for id: 
    - missing_count(id)
    - duplicate_count(id)
"""
scan.add_sodacl_yaml_str(checks)


result = scan.execute()
print(result)

print(data.columns.tolist())