-- Queens arts and cultural organizations, from Flushing Town Hall's Queens Arts Map.
-- The input already holds only approved records and only the public fields (see
-- `queens-arts-organizations-airtable` in datasets.yml). This tidies names and values
-- for reuse. It drops Airtable's internal record id and adds a point location. It adds
-- and drops nothing else.

create table output as
select
  -- No Airtable record id: it's an internal key, kept only in the private input table.
  trim(org_name)                                as org_name,
  tags                                          as category,
  tagline,
  description,
  -- Airtable choices sometimes end in a space ("Instagram "), which shows up as " ;".
  nullif(regexp_replace(trim(venue_spaces), '\s*;\s*', '; ', 'g'), '')    as venue_spaces,
  describe_venue_space                          as venue_space_description,
  founded::integer                              as founded,
  case trim(physical_address) when 'Yes' then true when 'No' then false end
                                                as has_physical_address,
  street,
  unit,
  city,
  state,
  zip_code,
  neighborhood,
  case trim(does_your_venue_accept_booking_requests)
    when 'Yes' then true when 'No' then false end
                                                as accepts_booking_requests,
  booking_request_form,
  email,
  phone,
  extension                                     as phone_extension,
  nullif(regexp_replace(trim(online_presence), '\s*;\s*', '; ', 'g'), '') as online_presence,
  website,
  instagram,
  facebook,
  linkedin,
  other                                         as other_link,
  additional_information,
  -- Types are set here, not taken from the input: a column that's empty in every row
  -- arrives as text, and st_point needs numbers.
  latitude::double                              as latitude,
  longitude::double                             as longitude,
  case when latitude is not null and longitude is not null
       then st_point(longitude::double, latitude::double) end as geom
from queens_arts_organizations_airtable;
