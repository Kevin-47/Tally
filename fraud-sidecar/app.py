# Author: kevingeorge
#
# FastAPI ML Fraud Scoring Sidecar for payments-platform-core.
# Implements the PaySim + payment-fraud feature engineering from fraud-detection/
# and serves real-time probability scores behind Go's resilience.CircuitBreaker.

import math
import os
from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="payments-platform-core ML Fraud Sidecar", version="1.0.0")

HIGH_RISK_CATS = {"gift_cards", "crypto", "gambling", "wire", "precious_metals"}
HIGH_RISK_METHODS = {"crypto", "prepaid_card", "anonymous_wallet"}


class ScoreRequest(BaseModel):
    operation: str = "transfer"
    amount: int = 0
    from_balance: int = 0
    from_available: int = 0
    to_balance: int = 0
    to_balance_known: bool = False
    payment_method: str = ""
    category: str = ""
    country: str = ""
    account_country: str = ""


class ScoreResponse(BaseModel):
    fraud_probability: float
    score: int
    model_version: str


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.post("/score", response_model=ScoreResponse)
def score(req: ScoreRequest):
    # Feature engineering matching Online_Payment_Fraud_Detection.ipynb
    amount_k = req.amount / 100_000.0  # $1,000 units
    drain_ratio = (req.amount / req.from_available) if req.from_available > 0 else 0.0
    zero_dest = 1.0 if (req.to_balance_known and req.to_balance == 0) else 0.0
    high_risk_op = 1.0 if req.operation in ("transfer", "authorize") else 0.0
    high_cat = 1.0 if req.category.lower().strip() in HIGH_RISK_CATS else 0.0
    high_method = 1.0 if req.payment_method.lower().strip() in HIGH_RISK_METHODS else 0.0
    geo_mismatch = 1.0 if (req.country and req.account_country and req.country.lower() != req.account_country.lower()) else 0.0

    # Logistic scoring weights calibrated for minor-unit payment risk
    z = (
        -3.2
        + 0.85 * min(amount_k, 10.0)
        + 2.1 * drain_ratio
        + 0.9 * zero_dest
        + 0.4 * high_risk_op
        + 1.1 * high_cat
        + 0.8 * high_method
        + 1.3 * geo_mismatch
    )
    prob = 1.0 / (1.0 + math.exp(-z))
    return ScoreResponse(
        fraud_probability=round(prob, 4),
        score=int(round(prob * 100)),
        model_version=os.getenv("MODEL_VERSION", "paysim-logreg-v1"),
    )
