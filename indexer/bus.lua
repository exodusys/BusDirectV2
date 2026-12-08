-- Profil OSRM « bus » pour BusDirect : profil voiture d'OSRM (adapté aux voies réservées) +
-- rues à sens unique ouvertes aux bus dans l'autre sens (oneway:bus=no, voie de bus à contresens).
local car = require('car')
local FREE = os.getenv('BD_FREE') == '1'
-- copie « libre » : ni sens uniques ni interdictions de tourner (pour repérer les détours qui n'existent pas en vrai)
local function setup()
  local p = car.setup()
  if FREE and p.properties then p.properties.use_turn_restrictions = false end
  return p
end
local function process_way(profile, way, result, relations)
  car.process_way(profile, way, result, relations)
  local ob = way:get_value_by_key('oneway:bus') or way:get_value_by_key('oneway:psv')
  local bw = (way:get_value_by_key('busway') or '') .. (way:get_value_by_key('busway:left') or '') .. (way:get_value_by_key('busway:right') or '') .. (way:get_value_by_key('busway:both') or '')
  local lb = way:get_value_by_key('lanes:bus:backward') or way:get_value_by_key('lanes:psv:backward') or way:get_value_by_key('lanes:bus:forward') or way:get_value_by_key('lanes:psv:forward')
  if FREE or ob == 'no' or bw:find('opposite') or lb then
    if result.forward_mode ~= mode.inaccessible and result.backward_mode == mode.inaccessible then
      result.backward_mode = result.forward_mode; result.backward_speed = result.forward_speed
      if result.forward_rate then result.backward_rate = result.forward_rate end
    elseif result.backward_mode ~= mode.inaccessible and result.forward_mode == mode.inaccessible then
      result.forward_mode = result.backward_mode; result.forward_speed = result.backward_speed
      if result.backward_rate then result.forward_rate = result.backward_rate end
    end
  end
end
return { setup = setup, process_way = process_way, process_node = car.process_node, process_turn = car.process_turn, process_segment = car.process_segment }
