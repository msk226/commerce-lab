-- 쿠폰 발급 관문. KEYS[1]=남은 수량, KEYS[2]=발급받은 사용자 집합, ARGV[1]=사용자 ID
-- 반환: 1 통과, 0 매진, -1 이미 받음, -2 키 없음
local remaining = redis.call('GET', KEYS[1])
if not remaining then return -2 end
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return -1 end
if tonumber(remaining) <= 0 then return 0 end
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
return 1
