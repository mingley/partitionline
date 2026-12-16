"""Check public JoinGroup v3/v9 probe receipts from a single paired campaign."""
import collections
import hashlib
import json
import pathlib
import statistics
import struct

ASSIGNORS = ("range", "roundrobin", "cooperative-sticky")
CELLS = ((9,1,257),(9,2,257),(9,3,257),(3,2,257),(9,2,2049))

def get_receipts(tag):
    assert "test result: ok. 1 passed" in pathlib.Path(tag+".log").read_text()
    rows=pathlib.Path(tag+".malloc").read_text().splitlines()
    assert rows[0].startswith("total ")
    total,requested=map(int,rows[0].split()[1:])
    bins=collections.Counter({int(length):int(count) for length,count in (r.split() for r in rows[1:])})
    wire=pathlib.Path(tag+".wire").read_bytes()
    return wire, total, requested, bins

def check_wire(wire,version,count,parts):
    # Subscription schema v3. Check every advertised assignor, including on member-ID retry.
    at=0
    requests=0
    generations=([-1,-1] if version==9 else [-1])+[1,2,3]
    for generation in generations:
        observed,size=struct.unpack_from(">hI",wire,at)
        at+=6
        body=wire[at:at+size]
        at+=size
        assert observed==version and len(body)==size
        subscription=struct.pack(">hi",3,1)+b"\0\1t"+struct.pack(">ii",-1,int(generation!=-1))
        if generation!=-1:
            subscription+=b"\0\1t"+struct.pack(">i",parts)
            subscription+=b"".join(struct.pack(">i",p) for p in range(parts))
        subscription+=struct.pack(">i",generation)+b"\0\3dc1"
        assert len(subscription)==(26 if generation==-1 else 33+4*parts)
        def length(n,is_string):
            if version==3:
                return struct.pack(">h" if is_string else ">i",n)
            result=bytearray()
            n+=1
            while n>127:
                result.append((n&127)|128)
                n>>=7
            result.append(n)
            return result
        block=length(count,False)
        for name in ASSIGNORS[:count]:
            block+=length(len(name),True)+name.encode()+length(len(subscription),False)+subscription
            if version==9:
                block+=b"\0"
        assert bytes(block) in body
        requests+=1
    assert at==len(wire)
    return requests

def cell(version,count,parts):
    pairs=[]
    retained=None
    for i in range(1,5):
        key=f"{version}-{count}-{parts}-3-{i}"
        old,oc,ob,oh=get_receipts("old-"+key)
        new,nc,nb,nh=get_receipts("new-"+key)
        if retained is None:
            retained=old
        assert old==new==retained
        requests=check_wire(old,version,count,parts)
        # Removed temporary Vec<String> and Vec<(String,Vec<u8>)> on x86-64,
        # each copied name, and one subscription copy per assignor (retries reuse it).
        expected=collections.Counter()
        for size in [24*count,48*count]+[len(s) for s in ASSIGNORS[:count]]:
            expected[size]+=4
        expected[26]+=count
        expected[33+4*parts]+=3*count
        observed=oh.copy()
        observed.subtract(nh)
        assert observed[26]==count and observed[33+4*parts]==3*count
        observed.subtract(expected)
        pairs.append(dict(pair=i,first="old" if i%2 else "new",
                          malloc_old=oc,malloc_new=nc,saved_calls=oc-nc,
                          requested_old=ob,requested_new=nb,saved_bytes=ob-nb,
                          residual_histogram={k:v for k,v in observed.items() if v}))
    return dict(version=version,assignors=ASSIGNORS[:count],partitions=parts,
                bodies_per_process=requests,framed_sha256=hashlib.sha256(retained).hexdigest(),
                predicted_calls=sum(expected.values()),predicted_bytes=sum(k*v for k,v in expected.items()),
                median_saved_calls=statistics.median(r["saved_calls"] for r in pairs),
                median_saved_bytes=statistics.median(r["saved_bytes"] for r in pairs),pairs=pairs)

rows=[cell(*case) for case in CELLS]
print(json.dumps(dict(processes=len(rows)*8,bodies=sum(c["bodies_per_process"]*8 for c in rows),cells=rows),indent=2))
