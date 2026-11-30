package org.flexlb.dao.constraint;

import org.flexlb.dao.loadbalance.Request;

public final class InputTokensConstraint extends InputTokenRange implements BucketConstraint {

    static final String TYPE = "INPUT_TOKENS";

    @Override
    public String getType() {
        return TYPE;
    }

    @Override
    public boolean matches(Request request) {
        return matches(request.getSeqLen());
    }
}
