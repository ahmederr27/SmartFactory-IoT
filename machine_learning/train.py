import json
from machine_learning.model import train, MODEL_PATH

if __name__ == "__main__":
    bundle = train()
    print(json.dumps(bundle["report"], ensure_ascii=False, indent=2, sort_keys=True))
    print("Modèle sauvegardé :", MODEL_PATH)
