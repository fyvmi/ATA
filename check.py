import time
from bench_common import make_estimates


    
def make_packet(sequence, target_count):
    data = make_estimates(target_count, sequence)
    return {

    "schema_version": 1,
    "sequence": sequence,
    "target_count": target_count,
    "published_time": time.perf_counter(),
    "data": data,
    }



def validate_packet(packet):
    beklenen = make_estimates(packet["target_count"], packet["sequence"])

    if beklenen == packet["data"]:
        return "OK"
    else:
        return find_mismatches(packet)
    

def find_mismatches(packet):
    expected = make_estimates(packet["target_count"], packet["sequence"])
    problems = []

    for target_id, exp_target in expected.items():
        got_target = packet["data"].get(target_id)
        if got_target is None:
           problems.append(f"hedef {target_id} yok")
           continue
        for field, exp_value in exp_target.items():
            got_value = got_target.get(field)
            if got_value != exp_value:
                problems.append(f"hedef {target_id} alan {field} beklenen {exp_value} ama alinan {got_value}")
    return problems

h0 = make_packet(0, 10)

p = make_packet(0, 30)
print("30 temiz:", validate_packet(p))
