from confluent_kafka import Producer
import csv
import json
import sys 
import time
import datetime

def on_delivery(err, msg):
    if err is not None:
        print(f"Poruka nije mogla da bude poslata: {err}")
    else:
        print(f"Poruka poslata: {msg.topic} [{msg.partition}] @ {msg.offset}")

if __name__ == '__main__':

    producer = Producer({'bootstrap.servers': 'kafka:9092'})

    with open('emissions_novisad.csv') as emissions:
        data = csv.DictReader(emissions, delimiter=';')
        while True:
            for row in data:
                          
                emission_info = {}
                emission_info['timestep_time'] = float(row['timestep_time'])
                emission_info['vehicle_co'] = float(row['vehicle_CO']) 
                emission_info['vehicle_co2'] = float(row['vehicle_CO2'])
                emission_info['vehicle_hc'] = float(row['vehicle_HC'])
                emission_info['vehicle_nox'] = float(row['vehicle_NOx']) 
                emission_info['vehicle_pmx'] = float(row['vehicle_PMx']) 
                emission_info['vehicle_angle'] = float(row['vehicle_angle']) 
                emission_info['vehicle_eclass'] = row['vehicle_eclass']
                emission_info['vehicle_electricity'] = float(row['vehicle_electricity']) 
                emission_info['vehicle_id'] = row['vehicle_id'] 
                emission_info['vehicle_lane'] = row['vehicle_lane']
                emission_info['vehicle_fuel'] = float(row['vehicle_fuel']) 
                emission_info['vehicle_noise'] = float(row['vehicle_noise']) 
                emission_info['vehicle_pos'] = float(row['vehicle_pos']) 
                emission_info['vehicle_route'] = row['vehicle_route']
                emission_info['vehicle_speed'] = float(row['vehicle_speed']) 
                emission_info['vehicle_type'] = row['vehicle_type']
                emission_info['vehicle_waiting'] = float(row['vehicle_waiting']) 
                emission_info['vehicle_x'] = float(row['vehicle_x']) 
                emission_info['vehicle_y'] = float(row['vehicle_y'])

                vehicle_info = {}
                vehicle_info['timestep_time'] = float(row['timestep_time'])
                vehicle_info['vehicle_angle'] = float(row['vehicle_angle']) 
                vehicle_info['vehicle_id'] = row['vehicle_id'] 
                vehicle_info['vehicle_lane'] = row['vehicle_lane']
                vehicle_info['vehicle_pos'] = float(row['vehicle_pos']) 
                vehicle_info['vehicle_speed'] = float(row['vehicle_speed']) 
                vehicle_info['vehicle_type'] = row['vehicle_type']
                vehicle_info['vehicle_x'] = float(row['vehicle_x']) 
                vehicle_info['vehicle_y'] = float(row['vehicle_y']) 

                # Podela na kvadrante 45.249380, 19.824556 - Futoski park kao centar 
                #"vehicle_x": 19.862708, "vehicle_y": 45.25474,

                # if emission_info['vehicle_x'] > 19.824556:
                #     if  emission_info['vehicle_y'] > 45.249380:
                #         emission_info['vehicle_zone'] =  "NE" 
                #     else:
                #         emission_info['vehicle_zone'] =  "NW"
                # else:
                #     if emission_info['vehicle_y'] > 45.249380:
                #         emission_info['vehicle_zone'] =  "SE"
                #     else:
                #         emission_info['vehicle_zone'] =  "SW"

                producer.produce('novisad-emission', key = 'novisad', value = json.dumps(emission_info), callback=on_delivery)
                producer.produce('novisad-fcd', key = 'novisad', value = json.dumps(vehicle_info), callback=on_delivery)
                time.sleep(0.1)

    # root
#  |-- timestep_time: double (nullable = true)
#  |-- vehicle_CO: double (nullable = true)
#  |-- vehicle_CO2: double (nullable = true)
#  |-- vehicle_HC: double (nullable = true)
#  |-- vehicle_NOx: double (nullable = true)
#  |-- vehicle_PMx: double (nullable = true)
#  |-- vehicle_angle: double (nullable = true)
#  |-- vehicle_eclass: string (nullable = true)
#  |-- vehicle_electricity: double (nullable = true)
#  |-- vehicle_fuel: double (nullable = true)
#  |-- vehicle_id: string (nullable = true)
#  |-- vehicle_lane: string (nullable = true)
#  |-- vehicle_noise: double (nullable = true)
#  |-- vehicle_pos: double (nullable = true)
#  |-- vehicle_route: string (nullable = true)
#  |-- vehicle_speed: double (nullable = true)
#  |-- vehicle_type: string (nullable = true)
#  |-- vehicle_waiting: double (nullable = true)
#  |-- vehicle_x: double (nullable = true)
#  |-- vehicle_y: double (nullable = true)